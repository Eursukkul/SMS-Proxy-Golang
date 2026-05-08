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
	go func() {
		for update := range u.C {
			for messageID, status := range update {
				internalStatus, err := mapToInternalStatus(status)
				if err != nil {
					go func(id fastsmsing.MessageID, st fastsmsing.MessageStatus, e error) {
						u.Errors <- statusUpdateError{err: e, messageID: id, status: st}
					}(messageID, status, err)
					continue
				}
				err = u.repository.update(messageID, internalStatus)
				if err != nil {
					go func(id fastsmsing.MessageID, st fastsmsing.MessageStatus, e error) {
						u.Errors <- statusUpdateError{err: e, messageID: id, status: st}
					}(messageID, status, err)
				}
			}
		}
	}()
}

func mapToInternalStatus(status fastsmsing.MessageStatus) (MessageStatus, error) {
	for _, mappableStatus := range allStatuses {
		if string(status) == string(mappableStatus) {
			return mappableStatus, nil
		}
	}
	return "", fmt.Errorf("cannot map status %s to any known status", status)
}
