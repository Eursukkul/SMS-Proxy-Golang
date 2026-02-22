package smsproxy

import (
	"gitlab.com/devskiller-tasks/messaging-app-golang/fastsmsing"
	"sync"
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
	if err := b.repository.save(ID); err != nil {
		return err
	}

	fastMessage := fastsmsing.Message{
		PhoneNumber: message.PhoneNumber,
		Message:     message.Message,
		MessageID:   ID,
	}

	var batch []fastsmsing.Message
	b.lock.Lock()
	b.messagesToSend = append(b.messagesToSend, fastMessage)

	if len(b.messagesToSend) >= b.config.minimumInBatch {
		batch = b.messagesToSend
		b.messagesToSend = make([]fastsmsing.Message, 0)
	}
	b.lock.Unlock()

	if len(batch) > 0 {
		go func(messages []fastsmsing.Message) {
			maxAttempts := calculateMaxAttempts(b.config.maxAttempts)
			var lastErr error
			for currentAttempt := 1; currentAttempt <= maxAttempts; currentAttempt++ {
				lastErr = b.client.Send(messages)
				if lastErr == nil || lastAttemptFailed(currentAttempt, maxAttempts, lastErr) {
					sendStatistics(messages, lastErr, currentAttempt, maxAttempts, b.statistics)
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
