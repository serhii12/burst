package release

import "fmt"

// upgradeStage is how far an upgrade has come. The old binary runs until stageCommitted.
type upgradeStage uint8

const (
	stageStart      upgradeStage = iota
	stageClassified              // burst may replace this binary
	stageLatest                  // a newer release exists
	stageVerified                // its archive has the right digest and the right content
	stageStaged                  // the new binary is complete on the disk, next to the old one
	stageCommitted               // the new binary is in place, but a power cut could undo it
	stageDurable                 // nothing can undo it
	stageNoOp                    // the installed version is the latest or newer
)

// upgradeEvent is what moves an upgrade on. An error is no event: it ends the upgrade.
type upgradeEvent uint8

const (
	eventAllowed upgradeEvent = iota
	eventNewer
	eventCurrent
	eventVerified
	eventStaged
	eventRenamed
	eventSynced
)

// nextStage is the whole life of an upgrade. Everything that it doesn't list is impossible.
func nextStage(from upgradeStage, on upgradeEvent) (upgradeStage, bool) {
	type step struct {
		from upgradeStage
		on   upgradeEvent
	}
	to, ok := map[step]upgradeStage{
		{stageStart, eventAllowed}:      stageClassified,
		{stageClassified, eventCurrent}: stageNoOp,
		{stageClassified, eventNewer}:   stageLatest,
		{stageLatest, eventVerified}:    stageVerified,
		{stageVerified, eventStaged}:    stageStaged,
		{stageStaged, eventRenamed}:     stageCommitted,
		{stageCommitted, eventSynced}:   stageDurable,
	}[step{from, on}]
	return to, ok
}

func (s upgradeStage) after(on upgradeEvent) (upgradeStage, error) {
	to, ok := nextStage(s, on)
	if !ok {
		return s, fmt.Errorf("an upgrade in stage %d can't take event %d", s, on)
	}
	return to, nil
}

// changed reports whether the new binary is the one that runs next.
func (s upgradeStage) changed() bool { return s == stageCommitted || s == stageDurable }
