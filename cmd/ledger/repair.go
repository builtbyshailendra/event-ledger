package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/builtbyshailendra/event-ledger/bus"
	"github.com/builtbyshailendra/event-ledger/internal/schema"
	"github.com/builtbyshailendra/event-ledger/projector"
	"github.com/builtbyshailendra/event-ledger/relay"
	"github.com/builtbyshailendra/event-ledger/repair"
)

// repairDemo plays repair.Story against a throwaway database named
// event_ledger_repair_test, prints each step, and writes the result for the
// README and docs/repair.html.
func repairDemo(admin, out, docs string) error {
	ctx := context.Background()
	a, err := pgxpool.New(ctx, admin)
	if err != nil {
		return err
	}
	defer a.Close()
	const db = "event_ledger_repair_test"
	for _, q := range []string{"DROP DATABASE IF EXISTS " + db + " WITH (FORCE)", "CREATE DATABASE " + db} {
		if _, err := a.Exec(ctx, q); err != nil {
			return err
		}
	}
	defer a.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)") //nolint:errcheck
	pool, err := pgxpool.New(ctx, strings.Replace(admin, "/postgres?", "/"+db+"?", 1))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := schema.Apply(ctx, pool); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "ledger-repair-nats")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ns, err := bus.Server(dir, 0)
	if err != nil {
		return err
	}
	defer ns.Shutdown()
	nc, js, err := bus.Connect(ns.ClientURL(), "repair-demo")
	if err != nil {
		return err
	}
	defer nc.Close()
	if err := bus.Setup(ctx, js, 0); err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = (&relay.Relay{Pool: pool, JS: js}).Run(rctx) }()
	go func() { _ = (&projector.Projector{Pool: pool, JS: js, Name: "balances"}).Run(rctx) }()

	res, err := repair.Story(ctx, repair.Env{Pool: pool, JS: js, Consumer: "balances"})
	if err != nil {
		return err
	}
	for _, s := range res.Steps {
		missing := 0
		for _, r := range s.Rows {
			if !r.InLedger {
				missing++
			}
		}
		gap := int64(0)
		for acct, v := range s.Reference {
			gap += v - s.Projection[acct]
		}
		line := fmt.Sprintf("%-36s provider %2d, not in ledger %d, gap %+5d, local check %d diffs", s.Step, len(s.Rows), missing, gap, s.LocalCheck)
		if s.Run != nil {
			r := s.Run
			var found []string
			for _, f := range r.Found {
				found = append(found, f.ID+" "+f.Outcome)
			}
			line += fmt.Sprintf("\n    read from %s: %d pages, %d listed, %d repeats; found [%s]; checkpoint %s -> %s; end %v",
				r.From.Format("15:04:05"), r.Pages, r.Listed, r.Repeats, strings.Join(found, ", "),
				clock(r.CheckpointWas), clock(r.CheckpointNow), r.ReachedEnd)
		}
		fmt.Println(line)
	}
	fmt.Printf("duplicate effects %d, unresolved gaps %d, stored twice in the stream %d, projection matched the reference %.1f ms after the last run\n",
		res.DuplicateEffects, res.UnresolvedGaps, res.StreamDuplicates, res.LagMS)
	if res.DuplicateEffects != 0 || res.UnresolvedGaps != 0 || res.StreamDuplicates != 0 {
		return fmt.Errorf("the repair left something wrong")
	}
	if out != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	if docs != "" {
		b, _ := json.Marshal(res)
		js := "// Written by `go run ./cmd/ledger repair-demo`. Do not edit.\nwindow.REPAIR = " + string(b) + ";\n"
		if err := os.WriteFile(docs, []byte(js), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func clock(t time.Time) string {
	if t.IsZero() {
		return "none"
	}
	return t.Format("15:04:05")
}
