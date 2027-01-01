package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

type deletionState uint8

const (
	delHidden deletionState = iota
	delDue
	delFailing
	delRunning
	delAwake
	delObserved

	delGone
	delGivenUp
	delIgnored
	delBlocked
	delRefused
	delPending
	delDisputed // an answer named another sandbox, so nobody touches either of them
	delUntried
)

func (s deletionState) ended() bool { return s >= delGone }

type deletionEvent uint8

const (
	evProven deletionEvent = iota
	evAskGone
	evAskTaken
	evAskFailed
	evLookGone
	evLookRunning
	evLookAwake
	evLookSilent
	evLookFailed
	evLookRefused
	evForeign
	evTimeUp
)

type deletionNote uint8

const (
	noteNothing deletionNote = iota
	noteRuns
	noteForget // drop the operation, or each pass would ask about it again
	noteStalled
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
	proof lease.Evidence
}

// A pair that isn't here changes nothing, so a doubt never counts as a proof.
func (s deletionState) after(ev deletionEvent) deletionStep {
	switch (deletionKey{s, ev}) {
	case deletionKey{delHidden, evProven}:
		return deletionStep{next: delDue}
	case deletionKey{delHidden, evLookGone},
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

// The disk must know of the deletion before the cloud does.
func (e *Engine) intend(h *lease.Held, work lease.Work) error {
	err := h.Apply(lease.DeletionBegins{Work: work})
	e.emit("deleting", h.Lease(), "")
	return err
}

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

// A local disk error never stops the delete of a job, a missing claim does.
func (e *Engine) remove(ctx context.Context, h *lease.Held, p provider.Provider, c claim, work lease.Work) error {
	if c == unproven {
		return errForeign
	}
	if err := e.intend(h, work); err != nil && h.Lease().Kind == lease.KindSession {
		return err // its user can end it later, and the cloud stops it at the latest
	}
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
		if at, err = confirm(ctx, p, obs.Ref, confirmLimit); at.note != noteNothing {
			diskErr = record(h, at, "", err, work)
		}
	}
	if at.next == delGone {
		return diskErr
	}
	return errors.Join(err, diskErr)
}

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

func confirm(ctx context.Context, p provider.Provider, ref provider.Ref, patience time.Duration) (deletionStep, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	state, pause := delRunning, time.Duration(0)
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
