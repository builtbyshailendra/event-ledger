// Package repair finds business events an outside provider recorded but the
// ledger never received, and recovers them through the normal intake.
//
// The rest of this repo guarantees that every event the ledger accepted
// reaches the projections once. It can't notice an event that never arrived:
// a webhook the provider sent, logged as failed, and gave up on. Nothing
// local is out of step (the projection still matches the ledger), so local
// de-duplication and consistency checks all pass. Only the provider's own
// delivery history shows the gap.
//
// The reconciler pages through that history, a bounded number of pages per
// run, starting a little before its last checkpoint because providers log
// some events late and page boundaries overlap. Every provider event whose
// ID isn't a ledger command is missing. A dry run names them; a repair run
// feeds each one to the same Receiver the webhook uses, so it goes through
// the ledger, the outbox, the relay and the projector like any other event.
// The ledger's idempotency key is the provider's event ID, so if the original
// callback turns up during the repair, the effect still happens once.
package repair

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/builtbyshailendra/event-ledger/ledger"
)

// Payment is one business event at the provider: money received for an account.
type Payment struct {
	ID      string    `json:"id"`
	Account string    `json:"account"`
	Amount  int64     `json:"amount"`
	At      time.Time `json:"at"`
	// Delivery is what the provider recorded about its webhook: delivered or failed.
	Delivery string `json:"delivery"`
}

// Page is one page of the provider's delivery history.
type Page struct {
	Payments []Payment
	// Complete is false when the provider says the page is partial (it timed
	// out assembling it, or a shard didn't answer). Such a page can't prove
	// anything is missing, so the reconciler stops on it.
	Complete bool
}

// Provider is a fake payments provider: it keeps a delivery history and
// serves it in pages, like a provider's "list events" API.
type Provider struct {
	mu       sync.Mutex
	log      []Payment
	calls    int
	partialN map[int]bool // page calls (1-based) that come back partial
}

// NewProvider returns an empty provider.
func NewProvider() *Provider { return &Provider{partialN: map[int]bool{}} }

// Record adds a payment to the history. A payment recorded late can have an
// At earlier than payments already listed.
func (p *Provider) Record(pay Payment) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.log = append(p.log, pay)
	sort.SliceStable(p.log, func(i, j int) bool {
		if !p.log[i].At.Equal(p.log[j].At) {
			return p.log[i].At.Before(p.log[j].At)
		}
		return p.log[i].ID < p.log[j].ID
	})
}

// PartialOnCall makes the n-th page call from now come back incomplete.
func (p *Provider) PartialOnCall(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.partialN[p.calls+n] = true
}

// Page lists payments with At at or after since, oldest first, at most limit.
// The boundary is inclusive, so consecutive pages overlap at the instant
// they meet: the same payment can be listed twice.
func (p *Provider) Page(_ context.Context, since time.Time, limit int) (Page, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	var out []Payment
	for _, pay := range p.log {
		if !pay.At.Before(since) {
			out = append(out, pay)
			if len(out) == limit {
				break
			}
		}
	}
	if p.partialN[p.calls] {
		return Page{Payments: out[:len(out)/2], Complete: false}, nil
	}
	return Page{Payments: out, Complete: true}, nil
}

// All is the whole history, for building the reference.
func (p *Provider) All() []Payment {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.log)
}

// Reference is what each account's balance is if every payment arrived once.
func Reference(payments []Payment) map[string]int64 {
	ref := map[string]int64{}
	for _, p := range payments {
		ref[p.Account] += p.Amount
	}
	return ref
}

// Receiver is the webhook intake: one callback becomes one deposit, keyed by
// the provider's event ID. Repairs come in through here too.
type Receiver struct {
	Ledger *ledger.Ledger
	// Drop, if set, loses a callback before it reaches the ledger, like a
	// load balancer timeout. The provider logs the delivery as failed.
	Drop func(Payment) bool
}

// ErrDropped is what the provider sees for a callback that never arrived.
var ErrDropped = errors.New("callback lost before it reached the receiver")

// Handle takes one callback.
func (r *Receiver) Handle(ctx context.Context, p Payment) error {
	if r.Drop != nil && r.Drop(p) {
		return ErrDropped
	}
	return r.Ledger.Deposit(ctx, p.ID, p.Account, p.Amount)
}

// Reconciler compares the provider's history with the ledger.
type Reconciler struct {
	Pool     *pgxpool.Pool
	Provider interface {
		Page(ctx context.Context, since time.Time, limit int) (Page, error)
	}
	Receiver *Receiver
	Source   string        // checkpoint key, e.g. the provider's name
	Start    time.Time     // where to begin when there is no checkpoint
	PageSize int           // default 20
	MaxPages int           // pages per run, default 5: a run is bounded
	Lookback time.Duration // reread this far before the checkpoint, for late entries; default 15m
}

// Found is one provider payment the ledger doesn't have.
type Found struct {
	Payment
	// Outcome: missing (dry run), recovered, or arrived-meanwhile (the
	// original callback got there first; nothing to do).
	Outcome string `json:"outcome"`
}

// Run is what one run did.
type Run struct {
	DryRun        bool      `json:"dry_run"`
	From          time.Time `json:"from"`              // where the run started reading
	CheckpointWas time.Time `json:"checkpoint_was"`    // zero: none yet
	CheckpointNow time.Time `json:"checkpoint_now"`    // unchanged by a dry run
	Pages         int       `json:"pages"`             // complete pages read
	Listed        int       `json:"listed"`            // payments listed, repeats included
	Repeats       int       `json:"repeats"`           // listed more than once in this run (page overlap)
	Checked       int       `json:"checked"`           // distinct payments compared with the ledger
	Found         []Found   `json:"found"`             // not in the ledger when checked
	ReachedEnd    bool      `json:"reached_end"`       // the last page was short: nothing more to read
	Stopped       string    `json:"stopped,omitempty"` // why it stopped early, if it did
}

func (r *Reconciler) defaults() {
	if r.PageSize == 0 {
		r.PageSize = 20
	}
	if r.MaxPages == 0 {
		r.MaxPages = 5
	}
	if r.Lookback == 0 {
		r.Lookback = 15 * time.Minute
	}
}

// Checkpoint reads how far this source has been confirmed.
func (r *Reconciler) Checkpoint(ctx context.Context) (time.Time, error) {
	var t time.Time
	err := r.Pool.QueryRow(ctx, `SELECT checked_to FROM repair.checkpoint WHERE source = $1`, r.Source).Scan(&t)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	return t, err
}

func (r *Reconciler) save(ctx context.Context, t time.Time) error {
	_, err := r.Pool.Exec(ctx, `
		INSERT INTO repair.checkpoint (source, checked_to) VALUES ($1, $2)
		ON CONFLICT (source) DO UPDATE SET checked_to = greatest(repair.checkpoint.checked_to, EXCLUDED.checked_to),
		                                   updated_at = clock_timestamp()`, r.Source, t)
	return err
}

// Reconcile makes one bounded pass. With dryRun it only reports.
func (r *Reconciler) Reconcile(ctx context.Context, dryRun bool) (Run, error) {
	r.defaults()
	cp, err := r.Checkpoint(ctx)
	if err != nil {
		return Run{}, err
	}
	run := Run{DryRun: dryRun, CheckpointWas: cp, CheckpointNow: cp}
	since := r.Start
	if !cp.IsZero() {
		since = cp.Add(-r.Lookback)
		if since.Before(r.Start) {
			since = r.Start
		}
	}
	run.From = since
	seen := map[string]bool{}
	for run.Pages < r.MaxPages {
		page, err := r.Provider.Page(ctx, since, r.PageSize)
		if err != nil {
			run.Stopped = "provider error: " + err.Error()
			return run, nil
		}
		if !page.Complete {
			run.Stopped = fmt.Sprintf("the provider returned an incomplete page from %s; progress kept at %s",
				since.UTC().Format(time.RFC3339), run.CheckpointNow.UTC().Format(time.RFC3339))
			return run, nil
		}
		run.Pages++
		var fresh []Payment
		for _, p := range page.Payments {
			run.Listed++
			if seen[p.ID] {
				run.Repeats++
				continue
			}
			seen[p.ID] = true
			fresh = append(fresh, p)
		}
		missing, err := r.absent(ctx, fresh)
		if err != nil {
			return run, err
		}
		run.Checked += len(fresh)
		for _, p := range missing {
			f := Found{Payment: p, Outcome: "missing"}
			if !dryRun {
				if f.Outcome, err = r.recover(ctx, p); err != nil {
					return run, fmt.Errorf("recovering %s: %w", p.ID, err)
				}
			}
			run.Found = append(run.Found, f)
		}
		short := len(page.Payments) < r.PageSize
		if n := len(page.Payments); n > 0 {
			last := page.Payments[n-1].At
			if !short && !last.After(since) {
				run.Stopped = fmt.Sprintf("more than %d payments share one instant; raise the page size", r.PageSize)
				return run, nil
			}
			if !dryRun {
				if err := r.save(ctx, last); err != nil {
					return run, err
				}
				if last.After(run.CheckpointNow) {
					run.CheckpointNow = last
				}
			}
			since = last
		}
		if short {
			run.ReachedEnd = true
			break
		}
	}
	return run, nil
}

func (r *Reconciler) absent(ctx context.Context, ps []Payment) ([]Payment, error) {
	if len(ps) == 0 {
		return nil, nil
	}
	ids := make([]string, len(ps))
	for i, p := range ps {
		ids[i] = p.ID
	}
	rows, err := r.Pool.Query(ctx, `SELECT id FROM ledger.commands WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	have, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	var out []Payment
	for _, p := range ps {
		if !slices.Contains(have, p.ID) {
			out = append(out, p)
		}
	}
	return out, nil
}

// recover sends a missing payment through the normal intake. If the original
// callback lands first, the ledger's idempotency key makes this a no-op.
func (r *Reconciler) recover(ctx context.Context, p Payment) (string, error) {
	var before bool
	if err := r.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ledger.commands WHERE id = $1)`, p.ID).Scan(&before); err != nil {
		return "", err
	}
	if before {
		return "arrived-meanwhile", nil
	}
	rec := *r.Receiver
	rec.Drop = nil // the repair path is ours; only the webhook's network loses calls
	if err := rec.Handle(ctx, p); err != nil {
		return "", err
	}
	return "recovered", nil
}
