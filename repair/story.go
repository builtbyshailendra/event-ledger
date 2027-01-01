package repair

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/builtbyshailendra/event-ledger/check"
	"github.com/builtbyshailendra/event-ledger/ledger"
)

// The story in the README, as data: one morning of payments, one callback
// lost, one payment the provider logs late, and two repair runs.
var (
	T0       = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	Accounts = []string{"acct-a", "acct-b", "acct-c"}
	LostID   = "pay-023"
	LateID   = "pay-061"
)

// Payments is the morning: one payment a minute for an hour.
func Payments() []Payment {
	var out []Payment
	for i := range 60 {
		out = append(out, Payment{ID: fmt.Sprintf("pay-%03d", i), Account: Accounts[i%len(Accounts)],
			Amount: int64(100 + 7*i), At: T0.Add(time.Duration(i) * time.Minute)})
	}
	return out
}

// Late is logged by the provider after the first repair run, with a time
// inside a window that run already read. Its callback failed too.
func Late() Payment {
	return Payment{ID: LateID, Account: "acct-b", Amount: 555, At: T0.Add(30*time.Minute + 30*time.Second), Delivery: "failed"}
}

// Row is one side-by-side line for the demo: the provider's record and
// whether the ledger has it.
type Row struct {
	Payment
	InLedger bool `json:"in_ledger"`
}

// Snapshot is the state at one step of the story.
type Snapshot struct {
	Step        string           `json:"step"`
	Rows        []Row            `json:"rows"`
	Projection  map[string]int64 `json:"projection"`
	Reference   map[string]int64 `json:"reference"`
	LocalCheck  int              `json:"local_check_diffs"` // accounts where the projection differs from the ledger
	Checkpoint  time.Time        `json:"checkpoint"`
	Run         *Run             `json:"run,omitempty"`
	LagMS       float64          `json:"lag_ms,omitempty"` // from the run's end until the projection matched the reference
	EffectsOnce bool             `json:"effects_once"`
}

// StoryResult is what the story measured.
type StoryResult struct {
	Steps             []Snapshot `json:"steps"`
	MissingNamed      []string   `json:"missing_named"`      // by the runs, in order
	DuplicateEffects  int        `json:"duplicate_effects"`  // commands applied more than once, anywhere
	UnresolvedGaps    int        `json:"unresolved_gaps"`    // provider payments still absent at the end
	StreamDuplicates  int        `json:"stream_duplicates"`  // stored twice in the stream
	LagMS             float64    `json:"lag_ms"`             // after the last repair run
	OriginalCallbacks []string   `json:"original_callbacks"` // delivered during the repair
}

// Env is what the story needs: a fresh database with the schema, a stream,
// and a relay and projector running.
type Env struct {
	Pool     *pgxpool.Pool
	JS       jetstream.JetStream
	Consumer string
}

// Story plays the README's story and checks each step.
func Story(ctx context.Context, env Env) (StoryResult, error) {
	var res StoryResult
	l := ledger.New(env.Pool)
	prov := NewProvider()
	lost := map[string]bool{LostID: true}
	recv := &Receiver{Ledger: l, Drop: func(p Payment) bool { return lost[p.ID] }}
	for _, a := range Accounts {
		if err := l.Open(ctx, a); err != nil {
			return res, err
		}
	}
	for _, p := range Payments() {
		p.Delivery = "delivered"
		if err := recv.Handle(ctx, p); errors.Is(err, ErrDropped) {
			p.Delivery = "failed"
		} else if err != nil {
			return res, err
		}
		prov.Record(p)
	}
	rec := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: "provider", Start: T0,
		PageSize: 10, MaxPages: 5, Lookback: 15 * time.Minute}

	snap := func(step string, run *Run, lag float64) error {
		s, err := snapshotOf(ctx, env, prov, step, run, lag)
		if err != nil {
			return err
		}
		if cp, err := rec.Checkpoint(ctx); err == nil {
			s.Checkpoint = cp
		}
		res.Steps = append(res.Steps, s)
		return nil
	}
	if err := waitCaughtUp(ctx, env, time.Minute); err != nil {
		return res, err
	}
	if err := snap("after the morning: one callback lost", nil, 0); err != nil {
		return res, err
	}

	dry, err := rec.Reconcile(ctx, true)
	if err != nil {
		return res, err
	}
	if err := snap("dry run", &dry, 0); err != nil {
		return res, err
	}

	// Repair run 1. The original callback for the lost payment is delivered
	// again right after the repair recovered it, as providers retry.
	run1, err := rec.Reconcile(ctx, false)
	if err != nil {
		return res, err
	}
	for _, f := range run1.Found {
		delete(lost, f.ID)
		if err := recv.Handle(ctx, f.Payment); err != nil {
			return res, err
		}
		res.OriginalCallbacks = append(res.OriginalCallbacks, f.ID)
	}
	if err := waitCaughtUp(ctx, env, time.Minute); err != nil {
		return res, err
	}
	if err := snap("repair run 1", &run1, 0); err != nil {
		return res, err
	}

	// The provider logs a payment late, inside a window run 1 already read.
	prov.Record(Late())
	if err := snap("the provider logs a late payment", nil, 0); err != nil {
		return res, err
	}

	run2, err := rec.Reconcile(ctx, false)
	if err != nil {
		return res, err
	}
	done := time.Now()
	lag, err := waitReference(ctx, env, Reference(prov.All()), time.Minute)
	if err != nil {
		return res, err
	}
	res.LagMS = float64(time.Since(done).Microseconds()) / 1000
	_ = lag
	if err := snap("repair run 2", &run2, res.LagMS); err != nil {
		return res, err
	}

	for _, r := range []Run{dry, run1, run2} {
		for _, f := range r.Found {
			res.MissingNamed = append(res.MissingNamed, f.ID+" ("+f.Outcome+")")
		}
	}
	if err := env.Pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT command_id FROM ledger.entries
		GROUP BY command_id HAVING count(*) > 2) d`).Scan(&res.DuplicateEffects); err != nil {
		return res, err
	}
	final := &Reconciler{Pool: env.Pool, Provider: prov, Receiver: recv, Source: "final-audit", Start: T0, PageSize: 100, MaxPages: 10}
	audit, err := final.Reconcile(ctx, true)
	if err != nil {
		return res, err
	}
	res.UnresolvedGaps = len(audit.Found)
	rep, err := check.Stream(ctx, env.Pool, env.JS)
	if err != nil {
		return res, err
	}
	res.StreamDuplicates = rep.Duplicates
	return res, nil
}

func snapshotOf(ctx context.Context, env Env, prov *Provider, step string, run *Run, lag float64) (Snapshot, error) {
	s := Snapshot{Step: step, Run: run, LagMS: lag, Projection: map[string]int64{}}
	all := prov.All()
	s.Reference = Reference(all)
	ids := make([]string, len(all))
	for i, p := range all {
		ids[i] = p.ID
	}
	rows, err := env.Pool.Query(ctx, `SELECT id FROM ledger.commands WHERE id = ANY($1)`, ids)
	if err != nil {
		return s, err
	}
	have := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return s, err
		}
		have[id] = true
	}
	rows.Close()
	for _, p := range all {
		s.Rows = append(s.Rows, Row{Payment: p, InLedger: have[p.ID]})
	}
	if s.Projection, err = projection(ctx, env); err != nil {
		return s, err
	}
	diffs, err := check.Projection(ctx, env.Pool, env.Consumer)
	if err != nil {
		return s, err
	}
	s.LocalCheck = len(diffs)
	var dup int
	if err := env.Pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT command_id FROM ledger.entries
		GROUP BY command_id HAVING count(*) > 2) d`).Scan(&dup); err != nil {
		return s, err
	}
	s.EffectsOnce = dup == 0
	return s, nil
}

func projection(ctx context.Context, env Env) (map[string]int64, error) {
	out := map[string]int64{}
	rows, err := env.Pool.Query(ctx, `SELECT account, balance FROM views.balances WHERE consumer = $1`, env.Consumer)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var a string
		var b int64
		if err := rows.Scan(&a, &b); err != nil {
			return nil, err
		}
		out[a] = b
	}
	return out, rows.Err()
}

// waitCaughtUp waits until every ledger command is published and projected.
func waitCaughtUp(ctx context.Context, env Env, timeout time.Duration) error {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var pending, processed, commands int64
		if err := env.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM ledger.outbox WHERE published_at IS NULL),
			(SELECT count(*) FROM views.processed WHERE consumer = $1), (SELECT count(*) FROM ledger.commands)`,
			env.Consumer).Scan(&pending, &processed, &commands); err != nil {
			return err
		}
		if pending == 0 && processed == commands {
			return nil
		}
	}
	return errors.New("the projection didn't catch up")
}

// waitReference waits until the projection equals the reference balances.
func waitReference(ctx context.Context, env Env, ref map[string]int64, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	for deadline := start.Add(timeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		got, err := projection(ctx, env)
		if err != nil {
			return 0, err
		}
		same := len(got) == len(ref)
		for a, v := range ref {
			same = same && got[a] == v
		}
		if same {
			return time.Since(start), nil
		}
	}
	return 0, errors.New("the projection never matched the reference")
}
