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

	// Step 2: Build a fastsmsing.Message from the SendMessage and ID.
	//         Append it to b.messagesToSend under b.lock (use sync.RWMutex Lock/Unlock).
	//         If len(b.messagesToSend) >= b.config.minimumInBatch, grab the current slice
	//         as `batch` and reset b.messagesToSend to an empty slice before unlocking.

	// Step 3: If a batch was collected, launch a goroutine that retries b.client.Send(batch)
	//         up to calculateMaxAttempts(b.config.maxAttempts) times.
	//         Stop early on success or on the last failed attempt.
	//         Call sendStatistics(...) on success or final failure.
	panic("not implemented")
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
