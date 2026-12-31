package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

// deletionState is how far one sandbox is on its way out. A run and a reap go by the same
// states, whether a lease or a receipt remembers the sandbox.
type deletionState uint8

const (
	delHidden   deletionState = iota // no scan shows it, so the cloud must say whose it is first
	delDue                           // proven to be ours, and nobody has asked for its deletion
	delFailing                       // each request so far has failed
	delRunning                       // the cloud works on our request, only the proof is missing
	delAwake                         // the cloud should work on it, but the last look showed it alive
	delObserved                      // the cloud removes it, and no request of ours is known

	delGone     // the first of the states that end a pass
	delGivenUp  // the cloud has given our request up, so the next pass sends a new one
	delIgnored  // it stayed alive until the end of the pass, so the next one asks again too
	delBlocked  // the cloud neither goes on nor gives it up
	delRefused  // no request was taken
	delPending  // the cloud still works on it, or nobody knows
	delDisputed // an answer named another sandbox, so nobody touches either of them
	delUntried  // its turn never came
)

func (s deletionState) ended() bool { return s >= delGone }

// deletionEvent is what one request, one look or the clock says about a deletion.
type deletionEvent uint8

const (
	evProven  deletionEvent = iota // it's ours, and there is a reason to delete it
	evAskGone                      // the evAsk events answer a request
	evAskTaken
	evAskFailed
	evLookGone // the evLook events answer a question
	evLookRunning
	evLookAwake
	evLookSilent  // nothing that helps now, maybe later
	evLookFailed  // the operation will never finish
	evLookRefused // any other error
	evForeign     // an answer about another sandbox
	evTimeUp
)

// deletionNote is what has to be on the disk after a step.
type deletionNote uint8

const (
	noteNothing deletionNote = iota
	noteRuns
	noteForget  // drop the operation, or each pass would ask about it again
	noteStalled // keep it
	noteRefused
	noteGone
)

type deletionKey struct {
	state deletionState
	event deletionEvent
}

type deletionStep struct {
	next  deletionState
	note  deletionNote
	proof lease.Evidence // of delGone
}

// after is the whole life of a deletion. A pair that isn't here changes nothing, so a doubt
// never counts as a proof.
func (s deletionState) after(ev deletionEvent) deletionStep {
	switch (deletionKey{s, ev}) {
	case deletionKey{delHidden, evProven}:
		return deletionStep{next: delDue}
	case deletionKey{delHidden, evLookGone}, // nobody here has asked for that
		deletionKey{delDue, evLookGone},
		deletionKey{delObserved, evLookGone}:
		return deletionStep{next: delGone, note: noteGone, proof: lease.EvidenceNotFound}
	case deletionKey{delHidden, evLookRunning}:
		return deletionStep{next: delObserved}
	case deletionKey{delHidden, evLookSilent},
		deletionKey{delObserved, evTimeUp}:
		return deletionStep{next: delPending}
	case deletionKey{delHidden, evLookRefused},
		deletionKey{delHidden, evLookFailed},
		deletionKey{delObserved, evLookRefused},
		deletionKey{delObserved, evLookFailed}:
		return deletionStep{next: delBlocked}
	case deletionKey{delHidden, evForeign},
		deletionKey{delObserved, evForeign}:
		return deletionStep{next: delDisputed}
	case deletionKey{delHidden, evTimeUp},
		deletionKey{delDue, evTimeUp}:
		return deletionStep{next: delUntried}

	case deletionKey{delDue, evAskGone},
		deletionKey{delFailing, evAskGone}:
		return deletionStep{next: delGone, note: noteGone, proof: lease.EvidenceProvider}
	case deletionKey{delDue, evAskTaken},
		deletionKey{delFailing, evAskTaken}:
		return deletionStep{next: delRunning, note: noteRuns}
	case deletionKey{delDue, evAskFailed},
		deletionKey{delFailing, evAskFailed}:
		return deletionStep{next: delFailing}
	case deletionKey{delDue, evForeign},
		deletionKey{delFailing, evForeign}:
		return deletionStep{next: delDisputed, note: noteRefused}
	case deletionKey{delFailing, evTimeUp}:
		return deletionStep{next: delRefused, note: noteRefused}

	case deletionKey{delRunning, evLookGone},
		deletionKey{delAwake, evLookGone}:
		return deletionStep{next: delGone, note: noteGone, proof: lease.EvidenceOperation}
	case deletionKey{delRunning, evLookRunning},
		deletionKey{delRunning, evLookSilent},
		deletionKey{delAwake, evLookRunning},
		deletionKey{delAwake, evLookSilent}:
		return deletionStep{next: delRunning}
	case deletionKey{delRunning, evLookAwake},
		deletionKey{delAwake, evLookAwake}: // a cloud may lag behind, so only the end of the pass decides
		return deletionStep{next: delAwake}
	case deletionKey{delRunning, evLookFailed},
		deletionKey{delAwake, evLookFailed}:
		return deletionStep{next: delGivenUp, note: noteForget}
	case deletionKey{delAwake, evTimeUp}:
		return deletionStep{next: delIgnored, note: noteForget}
	case deletionKey{delRunning, evLookRefused},
		deletionKey{delAwake, evLookRefused}:
		return deletionStep{next: delBlocked, note: noteStalled}
	case deletionKey{delRunning, evForeign},
		deletionKey{delAwake, evForeign}:
		return deletionStep{next: delDisputed, note: noteStalled}
	case deletionKey{delRunning, evTimeUp}:
		return deletionStep{next: delPending}
	}
	return deletionStep{next: s}
}

// askEvent reads the answer to a delete request.
func askEvent(obs provider.Observation, err error) deletionEvent {
	switch {
	case errors.Is(err, errForeign):
		return evForeign
	case err == nil && obs.Phase == provider.PhaseGone, err != nil && provider.AsFault(err).Kind == provider.FaultGone:
		return evAskGone
	case err != nil:
		return evAskFailed
	}
	return evAskTaken
}

// lookEvent reads the answer to a question about a deletion. late says that the question ran
// out of time. Only the state knows whether a request of burst is behind the deletion.
func lookEvent(obs provider.Observation, err error, late bool) deletionEvent {
	switch {
	case err == nil && obs.Phase == provider.PhaseGone:
		return evLookGone
	case errors.Is(err, errForeign):
		return evForeign
	case err != nil && obs.Phase == provider.PhaseFailed:
		return evLookFailed
	case err != nil && (transient(err) || late):
		return evLookSilent
	case err != nil:
		return evLookRefused
	case obs.Phase == provider.PhaseRemoving || obs.Phase == provider.PhaseUnknown:
		return evLookRunning
	}
	return evLookAwake
}

// intend puts a deletion on the disk before the cloud hears of it.
func (e *Engine) intend(h *lease.Held, work lease.Work) error {
	err := h.Apply(lease.DeletionBegins{Work: work})
	e.emit("deleting", h.Lease(), "")
	return err
}

// record writes a step into the lease of the sandbox. It adds the begin of the deletion if the
// disk has refused that, or if only a receipt knew of the request.
func record(h *lease.Held, at deletionStep, op string, cause error, work lease.Work) error {
	if at.note == noteNothing {
		return nil
	}
	if h.Lease().Phase != lease.Deleting {
		if err := h.Apply(lease.DeletionBegins{Work: work}); err != nil {
			return err
		}
	}
	switch at.note {
	case noteRuns:
		return h.Apply(lease.DeletionRuns{Op: op})
	case noteForget, noteStalled:
		return h.Apply(lease.DeletionBlocked{Forget: at.note == noteForget})
	case noteRefused:
		return h.Apply(lease.DeletionBlocked{Detail: clip(h.Lease().Detail + " delete: " + Printable(cause.Error()))})
	}
	return h.Apply(lease.DeletionProven{Evidence: at.proof, Work: work})
}

// remove deletes the sandbox of a held lease and waits for the proof, all within
// ctx. A local disk error never stops the delete, a missing claim does.
func (e *Engine) remove(ctx context.Context, h *lease.Held, p provider.Provider, c claim, work lease.Work) error {
	if c == unproven {
		return errForeign
	}
	_ = e.intend(h, work) // record repeats it
	if c == absent {
		return record(h, delDue.after(evLookGone), "", nil, work)
	}
	ref := h.Lease().Ref()
	obs, err := provider.Observation{Ref: ref, Phase: provider.PhaseRemoving}, error(nil)
	if ref.DeleteOp == "" {
		obs, err = deleteOnce(ctx, p, ref, h.Lease().ID+"-d")
	}
	at := delDue.after(askEvent(obs, err))
	if at.next == delFailing {
		at = at.next.after(evTimeUp)
	}
	diskErr := record(h, at, obs.Ref.DeleteOp, err, work)
	if at.next == delRunning {
		if at, err = confirm(ctx, p, obs.Ref, confirmLimit); at.note != noteNothing { // it repeats all that the disk may lack
			diskErr = record(h, at, "", err, work)
		}
	}
	if at.next == delGone {
		return diskErr
	}
	return errors.Join(err, diskErr)
}

// deleteOnce asks for the deletion of one sandbox, with some patience for a cloud
// that is away. After the end of ctx it sends nothing.
func deleteOnce(ctx context.Context, p provider.Provider, ref provider.Ref, key string) (provider.Observation, error) {
	ctx, cancel := context.WithTimeout(ctx, cleanupLimit)
	defer cancel()
	for try := 1; ; try++ {
		if ctx.Err() != nil {
			return provider.Observation{Ref: ref}, provider.AsFault(ctx.Err())
		}
		obs, err := p.Delete(ctx, ref, fmt.Sprintf("%s%d", key, try))
		if obs, err = about(ref, obs, err); askEvent(obs, err) != evAskFailed || try >= 3 {
			return obs, err
		}
		if !rest(ctx, max(provider.AsFault(err).Wait(time.Now()), time.Duration(try+1)*time.Second)) {
			return obs, err
		}
	}
}

// confirm waits for the proof of a deletion that runs. Without it the answer is errRemoving,
// which is a debt and no success.
func confirm(ctx context.Context, p provider.Provider, ref provider.Ref, patience time.Duration) (deletionStep, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	state, pause := delRunning, time.Duration(0) // that the cloud asked for, never cut short
	for wait := 250 * time.Millisecond; ; wait = min(wait*2, 3*time.Second) {
		if sleep(ctx, max(wait, pause)) != nil {
			return state.after(evTimeUp), errRemoving
		}
		pause = 0
		obs, err := look(ctx, p, ref)
		ev := lookEvent(obs, err, ctx.Err() != nil)
		at := state.after(ev)
		if at.next.ended() {
			return at, err
		}
		if state = at.next; ev == evLookSilent {
			pause = provider.AsFault(err).Wait(time.Now())
		}
	}
}
