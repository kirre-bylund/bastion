// Command bastion is the control plane: it accepts outbound connections from
// dm connectors, holds their state, and shows it.
//
// It is a view, not a source of truth. Every unit, ask and message it holds
// arrived from a connector, and a connector that goes silent has its units
// marked unknown rather than remembered as working.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
	"github.com/kirre-bylund/bastion/internal/server"
)

// version is stamped at build time; a dev build reports "dev".
var version = "dev"

func main() {
	var (
		addr    = flag.String("addr", ":8787", "listen address")
		state   = flag.String("state", "", "state directory (default: $BASTION_STATE, else ~/.bastion)")
		showVer = flag.Bool("version", false, "print the version and exit")
		mint    = flag.String("mint", "", "mint a token for this node id, print it, and exit")
		revoke  = flag.String("revoke", "", "revoke this node's token and exit")
		nodes   = flag.Bool("nodes", false, "list the nodes that hold a token and exit")
		watch   = flag.Duration("watch", 0, "print the view every interval until interrupted")
	)
	flag.Parse()

	if *showVer {
		fmt.Println(version)
		return
	}

	dir, err := resolveStateDir(*state)
	if err != nil {
		log.Fatalf("bastion: %v", err)
	}
	tokenPath := filepath.Join(dir, "tokens.json")

	hub := server.New(server.DefaultConfig())
	if err := hub.Tokens().Load(tokenPath); err != nil {
		log.Fatalf("bastion: %v", err)
	}
	hub.SetTokenPath(tokenPath)

	// The token commands are the provisioning path: a connector needs a token
	// before it can dial, and the token has to outlive this process.
	//
	// Each runs as its own process, so the read-modify-write is done under an
	// interprocess lock. Without it two concurrent mints lose one another's
	// additions, and a mint racing a revoke can restore a revoked credential.
	switch {
	case *mint != "":
		var token string
		err := server.Provision(tokenPath, func(t *server.TokenStore) error {
			var err error
			token, err = t.Mint(*mint)
			return err
		})
		if err != nil {
			log.Fatalf("bastion: %v", err)
		}
		fmt.Println(token)
		return
	case *revoke != "":
		err := server.Provision(tokenPath, func(t *server.TokenStore) error {
			t.Revoke(*revoke)
			return nil
		})
		if err != nil {
			log.Fatalf("bastion: %v", err)
		}
		return
	case *nodes:
		for _, nodeID := range hub.Tokens().Nodes() {
			fmt.Println(nodeID)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	if *watch > 0 {
		go watchView(ctx, hub, *watch)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           hub.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("bastion %s listening on %s", version, *addr)
	err = srv.ListenAndServe()
	stop()
	if err != nil && err != http.ErrServerClosed {
		log.Fatalf("bastion: %v", err)
	}
}

// resolveStateDir finds the state directory: the flag, then the environment,
// then a default under the home directory.
func resolveStateDir(flagValue string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if env := os.Getenv("BASTION_STATE"); env != "" {
		return env, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("no state directory and no home directory: %w", err)
	}
	return filepath.Join(home, ".bastion"), nil
}

// watchView prints the view on an interval. It is the debug view 0003 asked
// for before any UI: the smallest thing that shows what bastion actually holds.
func watchView(ctx context.Context, hub *server.Hub, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			printView(hub)
		}
	}
}

// nodeView is one node as the view shows it.
type nodeView struct {
	Node      string            `json:"node"`
	Connected bool              `json:"connected"`
	Stale     bool              `json:"stale"`
	Units     []server.UnitView `json:"units"`
	Asks      []acp.Ask         `json:"asks"`
	Messages  []acp.Message     `json:"messages"`
}

// printView writes the view as JSON, which is the same shape a UI would read.
func printView(hub *server.Hub) {
	out := make([]nodeView, 0)
	for _, nodeID := range hub.Tokens().Nodes() {
		out = append(out, nodeView{
			Node:      nodeID,
			Connected: hub.Connected(nodeID),
			Stale:     hub.Stale(nodeID),
			Units:     hub.Units(nodeID),
			Asks:      hub.Asks(nodeID),
			Messages:  hub.Messages(nodeID),
		})
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		log.Printf("bastion: view: %v", err)
		return
	}
	fmt.Println(string(raw))
}
