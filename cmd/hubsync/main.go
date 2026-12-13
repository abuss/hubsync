// Command hubsync runs the hub, a sync client, or admin CLI subcommands
// against a running hub.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"hubsync/internal/blobstore"
	"hubsync/internal/client"
	"hubsync/internal/config"
	"hubsync/internal/hub"
)

const usage = `hubsync — hub-and-spoke bidirectional directory sync

Usage:
  hubsync hub     -config hub.yaml
  hubsync client  -config client.yaml
  hubsync reseed  -config client.yaml [-workers N]
  hubsync clients --hub URL --admin-token T
  hubsync sync    --hub URL --admin-token T <client-id>...
  hubsync pause   --hub URL --admin-token T <client-id>
  hubsync resume  --hub URL --admin-token T <client-id>
  hubsync log     --hub URL --admin-token T [--limit N]
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	sub, args := os.Args[1], os.Args[2:]
	var err error
	switch sub {
	case "hub":
		err = runHub(args)
	case "client":
		err = runClientSub(args)
	case "clients":
		err = runClientsCmd(args)
	case "sync":
		err = runCommandCmd(args, "trigger_sync")
	case "pause":
		err = runCommandCmd(args, "pause")
	case "resume":
		err = runCommandCmd(args, "resume")
	case "log":
		err = runLogCmd(args)
	case "reseed":
		err = runReseedCmd(args)
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n%s", sub, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "hubsync:", err)
		os.Exit(1)
	}
}

func runHub(args []string) error {
	fs := flag.NewFlagSet("hub", flag.ExitOnError)
	configPath := fs.String("config", "", "path to hub.yaml")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return fmt.Errorf("-config is required")
	}
	cfg, err := config.LoadHub(*configPath)
	if err != nil {
		return err
	}

	dataDir := config.ExpandHome(cfg.DataDir)
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	db, err := hub.OpenDB(filepath.Join(dataDir, "hub.db"))
	if err != nil {
		return err
	}
	blobs, err := blobstore.New(filepath.Join(dataDir, "blobs"))
	if err != nil {
		return err
	}
	e := hub.NewEngine(db, blobs)
	e.Compaction = hub.CompactConfig{
		ThresholdRows: cfg.Compaction.ThresholdRows,
		RetentionDays: cfg.Compaction.RetentionDays,
	}
	tokens := make(map[string]string, len(cfg.Clients))
	for _, c := range cfg.Clients {
		tokens[c.ID] = c.Token
	}

	srv := &http.Server{Addr: cfg.Listen, Handler: hub.Handler(e, hub.ServerConfig{AdminToken: cfg.AdminToken, Clients: tokens})}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutCtx)
	}()
	if cfg.TLS.Cert != "" && cfg.TLS.Key != "" {
		return srv.ListenAndServeTLS(cfg.TLS.Cert, cfg.TLS.Key)
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func runClientSub(args []string) error {
	fs := flag.NewFlagSet("client", flag.ExitOnError)
	configPath := fs.String("config", "", "path to client.yaml")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return fmt.Errorf("-config is required")
	}
	cfg, err := config.LoadClient(*configPath)
	if err != nil {
		return err
	}
	indexPath := filepath.Join(config.ExpandHome(cfg.DataDir), "index.json")
	if err := os.MkdirAll(config.ExpandHome(cfg.DataDir), 0o755); err != nil {
		return err
	}
	index, err := client.LoadIndex(indexPath)
	if err != nil {
		return err
	}
	c, err := client.New(cfg, index)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return c.Run(ctx)
}

// runReseedCmd re-uploads blobs the hub lost: it reads the client index and
// PUTs local copies of every indexed hash the hub reports missing.
func runReseedCmd(args []string) error {
	fs := flag.NewFlagSet("reseed", flag.ContinueOnError)
	configPath := fs.String("config", "", "client config file")
	workers := fs.Int("workers", 8, "parallel blob uploads")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return fmt.Errorf("-config is required")
	}
	cfg, err := config.LoadClient(*configPath)
	if err != nil {
		return err
	}
	indexPath := filepath.Join(config.ExpandHome(cfg.DataDir), "index.json")
	index, err := client.LoadIndex(indexPath)
	if err != nil {
		return err
	}
	hc := client.NewHTTPClient(cfg.Hub, cfg.ClientID, cfg.Token)
	roots := make(map[string]string, len(cfg.Sync))
	for _, e := range cfg.Sync {
		roots[e.Folder] = e.LocalPath
	}
	rep, err := client.Reseed(context.Background(), hc, index, roots, *workers, log.Printf)
	if err != nil {
		return err
	}
	log.Printf("reseed done: %d hashes checked, %d missing, %d uploaded (%.1f GB), %d failed",
		rep.Entries, rep.Missing, rep.Uploaded, float64(rep.Bytes)/(1<<30), rep.Failed)
	return nil
}

// adminFlags parses the shared --hub/--admin-token flags plus positionals.
func adminFlags(sub string, args []string) (baseURL, token string, rest []string, err error) {
	fs := flag.NewFlagSet(sub, flag.ExitOnError)
	hubURL := fs.String("hub", "", "hub URL")
	adminToken := fs.String("admin-token", "", "admin token")
	if err := fs.Parse(args); err != nil {
		return "", "", nil, err
	}
	if *hubURL == "" || *adminToken == "" {
		return "", "", nil, fmt.Errorf("--hub and --admin-token are required")
	}
	return strings.TrimSuffix(*hubURL, "/"), *adminToken, fs.Args(), nil
}

func adminRequest(method, url, token string, body []byte) (json.RawMessage, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s %s: %d %s", method, url, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return data, nil
}

func runClientsCmd(args []string) error {
	baseURL, token, _, err := adminFlags("clients", args)
	if err != nil {
		return err
	}
	return writeClients(os.Stdout, baseURL, token)
}

func writeClients(w io.Writer, baseURL, token string) error {
	data, err := adminRequest(http.MethodGet, baseURL+"/v1/admin/clients", token, nil)
	if err != nil {
		return err
	}
	var clients []struct {
		ID       string
		State    string
		LastSeen int64
		Pending  map[string]int64
	}
	if err := json.Unmarshal(data, &clients); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "CLIENT\tSTATE\tLAST SEEN\tPENDING")
	for _, c := range clients {
		pend := make([]string, 0, len(c.Pending))
		for f, n := range c.Pending {
			pend = append(pend, fmt.Sprintf("%s=%d", f, n))
		}
		sort.Strings(pend)
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", c.ID, c.State, relTime(c.LastSeen), strings.Join(pend, " "))
	}
	return tw.Flush()
}

func relTime(ts int64) string {
	if ts == 0 {
		return "never"
	}
	d := time.Since(time.UnixMilli(ts))
	if d < time.Minute {
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	}
	return fmt.Sprintf("%dm ago", int(d.Minutes()))
}

func runCommandCmd(args []string, cmd string) error {
	baseURL, token, ids, err := adminFlags(cmd, args)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return fmt.Errorf("at least one client-id is required")
	}
	return issueCommands(os.Stdout, baseURL, token, cmd, ids)
}

func issueCommands(w io.Writer, baseURL, token, cmd string, ids []string) error {
	body, _ := json.Marshal(map[string]string{"cmd": cmd})
	for _, id := range ids {
		if _, err := adminRequest(http.MethodPost, baseURL+"/v1/admin/clients/"+id+"/commands", token, body); err != nil {
			return err
		}
		fmt.Fprintf(w, "%s: %s queued\n", id, cmd)
	}
	return nil
}

func runLogCmd(args []string) error {
	fs := flag.NewFlagSet("log", flag.ExitOnError)
	hubURL := fs.String("hub", "", "hub URL")
	adminToken := fs.String("admin-token", "", "admin token")
	limit := fs.Int("limit", 100, "max rows")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *hubURL == "" || *adminToken == "" {
		return fmt.Errorf("--hub and --admin-token are required")
	}
	return writeLog(os.Stdout, strings.TrimSuffix(*hubURL, "/"), *adminToken, *limit)
}

func writeLog(w io.Writer, baseURL, token string, limit int) error {
	data, err := adminRequest(http.MethodGet, fmt.Sprintf("%s/v1/admin/changes?limit=%d", baseURL, limit), token, nil)
	if err != nil {
		return err
	}
	var rows []struct {
		Seq   int64
		Op    string
		Path  string
		Actor string
		Ts    int64
	}
	if err := json.Unmarshal(data, &rows); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "SEQ\tOP\tPATH\tACTOR\tTIME")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", r.Seq, r.Op, r.Path, r.Actor, time.UnixMilli(r.Ts).Format("2006-01-02 15:04:05"))
	}
	return tw.Flush()
}
