package smsproxy

import (
	"sync"

	"gitlab.com/devskiller-tasks/messaging-app-golang/fastsmsing"
)

type batchingClient interface {
	send(message SendMessage, ID MessageID) error
}

func newBatchingClient(
	repository repository,
	client fastsmsing.FastSmsingClient,
	config smsProxyConfig,
	statistics ClientStatistics,
) batchingClient {
	return &simpleBatchingClient{
		repository:     repository,
		client:         client,
		messagesToSend: make([]fastsmsing.Message, 0),
		config:         config,
		statistics:     statistics,
		lock:           sync.RWMutex{},
	}
}

type simpleBatchingClient struct {
	config         smsProxyConfig
	repository     repository
	client         fastsmsing.FastSmsingClient
	statistics     ClientStatistics
	messagesToSend []fastsmsing.Message
	lock           sync.RWMutex
}

func (b *simpleBatchingClient) send(message SendMessage, ID MessageID) error {
	// Step 1: Save the message ID via b.repository.save(ID). Return error if save fails.

	err := b.repository.save(ID)
	if err != nil {
		return err
	}
	b.lock.Lock()
	defer b.lock.Unlock()
	b.messagesToSend = append(b.messagesToSend, fastsmsing.Message{
		PhoneNumber: message.PhoneNumber,
		Message:     message.Message,
		MessageID:   ID,
	})
	if len(b.messagesToSend) >= b.config.minimumInBatch {
		batch := make([]fastsmsing.Message, len(b.messagesToSend))
		copy(batch, b.messagesToSend)
		b.messagesToSend = make([]fastsmsing.Message, 0)
		go func(batch []fastsmsing.Message) {
			maxAttempts := calculateMaxAttempts(b.config.maxAttempts)
			var lastErr error
			for attempt := 1; attempt <= maxAttempts; attempt++ {
				lastErr = b.client.Send(batch)
				if lastErr == nil || lastAttemptFailed(attempt, maxAttempts, lastErr) {
					go func(batch []fastsmsing.Message, lastErr error, attempt, maxAttempts int) {
						sendStatistics(batch, lastErr, attempt, maxAttempts, b.statistics)
					}(batch, lastErr, attempt, maxAttempts)
					return
				}
			}
		}(batch)
	}

	return nil
}

func calculateMaxAttempts(configMaxAttempts int) int {
	if configMaxAttempts < 1 {
		return 1
	}
	return configMaxAttempts
}

func lastAttemptFailed(currentAttempt int, maxAttempts int, currentAttemptError error) bool {
	return currentAttempt == maxAttempts && currentAttemptError != nil
}

func sendStatistics(messages []fastsmsing.Message, lastErr error, currentAttempt int, maxAttempts int, statistics ClientStatistics) {
	statistics.Send(clientResult{
		messagesBatch:  messages,
		err:            lastErr,
		currentAttempt: currentAttempt,
		maxAttempts:    maxAttempts,
	})
}
