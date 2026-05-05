package smsproxy

import (
	"fmt"

	"gitlab.com/devskiller-tasks/messaging-app-golang/fastsmsing"
)

type statusUpdateError struct {
	err       error
	messageID fastsmsing.MessageID
	status    fastsmsing.MessageStatus
}

type statusUpdater struct {
	C          chan map[fastsmsing.MessageID]fastsmsing.MessageStatus
	Errors     chan statusUpdateError
	repository repository
}

func newStatusUpdater(repository repository) statusUpdater {
	return statusUpdater{
		C:          make(chan map[string]fastsmsing.MessageStatus),
		repository: repository,
		Errors:     make(chan statusUpdateError)}
}

func (u statusUpdater) Start() {
	// Start a goroutine that ranges over u.C (a channel of map[MessageID]MessageStatus).
	// For each update received, iterate over the map entries and:
	//   1. Map the fastsmsing.MessageStatus to an internal MessageStatus using mapToInternalStatus().
	//      On error, send a statusUpdateError to u.Errors asynchronously and continue.
	//   2. Call u.repository.update(messageID, internalStatus).
	//      On error, send a statusUpdateError to u.Errors asynchronously.
	panic("not implemented")
}

func mapToInternalStatus(status fastsmsing.MessageStatus) (MessageStatus, error) {
	for _, mappableStatus := range allStatuses {
		if string(status) == string(mappableStatus) {
			return mappableStatus, nil
		}
	}
	return "", fmt.Errorf("cannot map status %s to any known status", status)
}
