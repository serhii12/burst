package release

import "fmt"

type upgradeStage uint8

const (
	stageStart upgradeStage = iota
	stageClassified
	stageLatest
	stageVerified
	stageStaged
	stageCommitted
	stageDurable
	stageNoOp
)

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

func (s upgradeStage) changed() bool { return s == stageCommitted || s == stageDurable }
