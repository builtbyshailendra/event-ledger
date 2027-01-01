package repair

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/builtbyshailendra/event-ledger/bus"
	"github.com/builtbyshailendra/event-ledger/internal/testenv"
	"github.com/builtbyshailendra/event-ledger/ledger"
	"github.com/builtbyshailendra/event-ledger/projector"
	"github.com/builtbyshailendra/event-ledger/relay"
)

// running gives a test a fresh database, an embedded NATS server, and a relay
// and projector running in this process.
func running(t *testing.T) Env {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	pool, _ := testenv.DB(t)
	ns, err := bus.Server(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	nc, js, err := bus.Connect(ns.ClientURL(), "repair-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.Setup(ctx, js, 0); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = (&relay.Relay{Pool: pool, JS: js, Poll: 50 * time.Millisecond}).Run(ctx) }()
	go func() { defer wg.Done(); _ = (&projector.Projector{Pool: pool, JS: js, Name: "balances"}).Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		nc.Close()
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	return Env{Pool: pool, JS: js, Consumer: "balances"}
}

func TestTheStory(t *testing.T) {
	env := running(t)
	res, err := Story(context.Background(), env)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"pay-023 (missing)", "pay-023 (recovered)", "pay-061 (recovered)"}
	if strings.Join(res.MissingNamed, ",") != strings.Join(want, ",") {
		t.Fatalf("named %v, want %v", res.MissingNamed, want)
	}
	if res.DuplicateEffects != 0 || res.UnresolvedGaps != 0 || res.StreamDuplicates != 0 {
		t.Fatalf("%+v", res)
	}
	morning := res.Steps[0]
	// Every local check passes, and the gap is still there.
	if morning.LocalCheck != 0 {
		t.Fatalf("local check found %d diffs", morning.LocalCheck)
	}
	if got, want := morning.Reference["acct-c"]-morning.Projection["acct-c"], int64(100+7*23); got != want {
		t.Fatalf("gap %d, want %d (pay-023 is acct-c's)", got, want)
	}
	dry := res.Steps[1]
	if !dry.Checkpoint.IsZero() || dry.Run.Found[0].Outcome != "missing" {
		t.Fatalf("the dry run changed something: %+v", dry)
	}
	run1, run2 := res.Steps[2].Run, res.Steps[4].Run
	if run1.ReachedEnd || run1.Pages != 5 || run1.Repeats == 0 {
		t.Fatalf("run 1 should be bounded with overlapping pages: %+v", run1)
	}
	if !run2.From.Equal(run1.CheckpointNow.Add(-15*time.Minute)) || !run2.ReachedEnd {
		t.Fatalf("run 2 should reread 15 minutes and reach the end: %+v", run2)
	}
	end := res.Steps[4]
	for a, v := range end.Reference {
		if end.Projection[a] != v {
			t.Fatalf("%s: projection %d, reference %d", a, end.Projection[a], v)
		}
	}
	if len(res.OriginalCallbacks) != 1 || !end.EffectsOnce {
		t.Fatalf("the original callback during repair: %v, effects once %v", res.OriginalCallbacks, end.EffectsOnce)
	}
}

// A partial page can't show that anything is missing. The run stops on it,
// keeps what the complete pages confirmed, and the next run carries on.
func TestAnIncompletePageStopsTheRunAndKeepsProgress(t *testing.T) {
	env := running(t)
	ctx := context.Background()
	l := ledger.New(env.Pool)
	prov := NewProvider()
	recv := &Receiver{Ledger: l, Drop: func(p Payment) bool { return p.ID == "pay-025" }}
	for _, a := range Accounts {
		if err := l.Open(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range Payments() {
		if err := recv.Handle(ctx, p); err != nil && !errors.Is(err, ErrDropped) {
			t.Fatal(err)
		}
		prov.Record(p)
	}
	rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: "provider", Start: T0, PageSize: 10, MaxPages: 10}
	prov.PartialOnCall(3)
	r1, err := rec.Reconcile(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Pages != 2 || !strings.Contains(r1.Stopped, "incomplete page") || len(r1.Found) != 0 {
		t.Fatalf("run 1: %+v", r1)
	}
	if want := T0.Add(18 * time.Minute); !r1.CheckpointNow.Equal(want) {
		t.Fatalf("checkpoint %v, want %v (the last payment of page 2)", r1.CheckpointNow, want)
	}
	r2, err := rec.Reconcile(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(r2.Found) != 1 || r2.Found[0].ID != "pay-025" || !r2.ReachedEnd {
		t.Fatalf("run 2: %+v", r2)
	}
	var n int
	if err := env.Pool.QueryRow(ctx, `SELECT count(*) FROM ledger.entries WHERE command_id = 'pay-025'`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("pay-025 has %d entry rows (%v), want 2", n, err)
	}
}

// The repair and twenty copies of the original callback at once: one effect.
func TestTheOriginalCallbackRacingTheRepairAppliesOnce(t *testing.T) {
	env := running(t)
	ctx := context.Background()
	l := ledger.New(env.Pool)
	if err := l.Open(ctx, "acct-a"); err != nil {
		t.Fatal(err)
	}
	p := Payment{ID: "pay-race", Account: "acct-a", Amount: 900, At: T0}
	prov := NewProvider()
	prov.Record(p)
	recv := &Receiver{Ledger: l}
	rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: "provider", Start: T0}
	var wg sync.WaitGroup
	errs := make(chan error, 21)
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- recv.Handle(ctx, p) }()
	}
	wg.Add(1)
	go func() { defer wg.Done(); _, err := rec.Reconcile(ctx, false); errs <- err }()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var n int64
	if err := env.Pool.QueryRow(ctx, `SELECT balance FROM ledger.accounts WHERE id = 'acct-a'`).Scan(&n); err != nil || n != 900 {
		t.Fatalf("balance %d (%v), want 900", n, err)
	}
	if _, err := waitReference(ctx, env, map[string]int64{"acct-a": 900}, 10*time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestDryRunWritesNothing(t *testing.T) {
	env := running(t)
	ctx := context.Background()
	l := ledger.New(env.Pool)
	if err := l.Open(ctx, "acct-a"); err != nil {
		t.Fatal(err)
	}
	prov := NewProvider()
	prov.Record(Payment{ID: "pay-x", Account: "acct-a", Amount: 5, At: T0})
	rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: &Receiver{Ledger: l}, Source: "p", Start: T0}
	r, err := rec.Reconcile(ctx, true)
	if err != nil || len(r.Found) != 1 || r.Found[0].Outcome != "missing" {
		t.Fatalf("%+v %v", r, err)
	}
	var cmds, cps int
	_ = env.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM ledger.commands WHERE id = 'pay-x'), (SELECT count(*) FROM repair.checkpoint)`).Scan(&cmds, &cps)
	if cmds != 0 || cps != 0 {
		t.Fatalf("dry run wrote %d commands, %d checkpoints", cmds, cps)
	}
}

// The control for the lookback: reading only from the checkpoint, a payment
// the provider logs late, behind the checkpoint, is never seen.
func TestWithoutLookbackALateEntryIsNeverSeen(t *testing.T) {
	env := running(t)
	ctx := context.Background()
	l := ledger.New(env.Pool)
	prov := NewProvider()
	recv := &Receiver{Ledger: l}
	for _, a := range Accounts {
		if err := l.Open(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range Payments() {
		if err := recv.Handle(ctx, p); err != nil {
			t.Fatal(err)
		}
		prov.Record(p)
	}
	for _, lookback := range []time.Duration{time.Nanosecond, 15 * time.Minute} {
		rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: lookback.String(), Start: T0, PageSize: 100, MaxPages: 1, Lookback: lookback}
		if r, err := rec.Reconcile(ctx, true); err != nil || len(r.Found) != 0 {
			t.Fatalf("%v %+v", err, r)
		}
		_ = rec.save(ctx, T0.Add(45*time.Minute)) // as if a run had confirmed up to 09:45
	}
	prov.Record(Late()) // logged now, dated 09:30:30
	for lookback, want := range map[time.Duration]int{time.Nanosecond: 0, 15 * time.Minute: 1} {
		rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: lookback.String(), Start: T0, PageSize: 100, MaxPages: 1, Lookback: lookback}
		r, err := rec.Reconcile(ctx, true)
		if err != nil || len(r.Found) != want {
			t.Fatalf("lookback %v: found %d, want %d (%v)", lookback, len(r.Found), want, err)
		}
	}
}
