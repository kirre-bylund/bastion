// Command bastion-connector is the dm side of the ACP wire: it dials a bastion
// control plane, reports this session's panes as units, and carries bastion's
// commands back to the dm CLI.
//
// It is a dm plugin, so it runs in a pane and dm hands it the session through
// the environment. It needs no dm change: every read and every command is a
// `dm ... --json` call, which is the whole plugin API.
//
// The connector is trusted infrastructure. It runs as the operator with full
// CLI access, so it is reviewed like a credential, not like a script.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// version is stamped at build time; a dev build reports "dev".
var version = "dev"

func main() {
	var (
		addr     = flag.String("addr", "", "bastion base URL, e.g. wss://bastion.example.ts.net")
		token    = flag.String("token", "", "node bearer token (default: $BASTION_TOKEN)")
		nodeID   = flag.String("node", "", "node id (default: $BASTION_NODE, else the hostname)")
		session  = flag.String("session", "", "dm session to report (default: $DM_SESSION)")
		stateDir = flag.String("state", "", "state directory (default: $DM_PLUGIN_STATE_DIR)")
		once     = flag.Bool("once", false, "connect, send one snapshot, and exit")
		showVer  = flag.Bool("version", false, "print the version and exit")
	)
	flag.Parse()

	if *showVer {
		fmt.Println(version)
		return
	}

	cfg, err := resolveConfig(*addr, *token, *nodeID, *session, *stateDir)
	if err != nil {
		log.Fatalf("bastion-connector: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	c := newConnector(cfg)
	if *once {
		err := c.runOnce(ctx)
		stop()
		if err != nil {
			log.Fatalf("bastion-connector: %v", err)
		}
		return
	}
	err = c.run(ctx)
	stop()
	if err != nil && ctx.Err() == nil {
		log.Fatalf("bastion-connector: %v", err)
	}
}

// config is everything the connector needs to reach one bastion.
type config struct {
	addr     string
	token    string
	nodeID   string
	session  string
	stateDir string

	// backoff bounds the redial delay. They are fields so a test can shrink
	// them without waiting seconds.
	minBackoff time.Duration
	maxBackoff time.Duration
}

// resolveConfig fills the config from flags and the environment, and refuses a
// config that cannot connect.
//
// The node id and the dm session are separate things and must not be
// conflated. The node id names this connector to bastion; the session names the
// dm session it reports on. Using the node id as the session made dm create a
// second, empty session with that name, so the connector reported a phantom
// session while the real one went unwatched.
//
// The environment is the plugin contract's own: DM_SESSION names the session,
// DM_PLUGIN_STATE_DIR is the connector's durable directory.
func resolveConfig(addr, token, nodeID, session, stateDir string) (config, error) {
	if addr == "" {
		addr = os.Getenv("BASTION_ADDR")
	}
	if token == "" {
		token = os.Getenv("BASTION_TOKEN")
	}
	if session == "" {
		session = os.Getenv("DM_SESSION")
	}
	if nodeID == "" {
		nodeID = os.Getenv("BASTION_NODE")
	}
	if nodeID == "" {
		host, err := os.Hostname()
		if err != nil {
			return config{}, fmt.Errorf("no node id and no hostname: %w", err)
		}
		nodeID = host
	}
	if stateDir == "" {
		stateDir = os.Getenv("DM_PLUGIN_STATE_DIR")
	}
	if stateDir == "" {
		return config{}, fmt.Errorf("no state directory: set --state or DM_PLUGIN_STATE_DIR")
	}
	if addr == "" {
		return config{}, fmt.Errorf("no bastion address: set --addr or BASTION_ADDR")
	}
	if token == "" {
		return config{}, fmt.Errorf("no token: set --token or BASTION_TOKEN")
	}
	return config{
		addr:       addr,
		token:      token,
		nodeID:     nodeID,
		session:    session,
		stateDir:   stateDir,
		minBackoff: time.Second,
		maxBackoff: 30 * time.Second,
	}, nil
}
