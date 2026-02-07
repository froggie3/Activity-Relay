package listener

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"github.com/yukimochi/Activity-Relay/models"
	"github.com/yukimochi/machinery-v1/v1"
	"github.com/yukimochi/machinery-v1/v1/tasks"
)

var (
	version      string
	GlobalConfig *models.RelayConfig

	// RelayActor : Relay's Actor
	RelayActor models.Actor

	MachineryServer *machinery.Server
	RedisClient     *redis.Client
	RelayState      models.RelayState
)

// Entrypoint starts the listener service.
func Entrypoint(g *models.RelayConfig, v string) error {
	var err error

	version = v
	GlobalConfig = g

	err = initialize(GlobalConfig)
	if err != nil {
		return err
	}

	logrus.Info("Starting Listener Service...")
	Start()

	return nil
}

func initialize(globalConfig *models.RelayConfig) error {
	var err error

	RedisClient = globalConfig.RedisClient()
	RelayState = models.NewState(RedisClient, true)
	RelayState.ListenNotify(nil)

	MachineryServer, err = models.NewMachineryServer(globalConfig)
	if err != nil {
		return err
	}

	RelayActor = models.NewActivityPubActorFromRelayConfig(globalConfig)

	return nil
}

// Start launches WebSocket connections to all configured Misskey sources.
func Start() {
	sources := GlobalConfig.ListenerSources()

	if len(sources) == 0 {
		logrus.Warn("No LISTENER sources configured. Listener will do nothing.")
		return
	}

	var wg sync.WaitGroup

	for _, source := range sources {
		wg.Add(1)
		go func(src models.ListenerSource) {
			defer wg.Done()
			client := NewMisskeyClient(src.Host, src.Token)
			client.Run()
		}(source)
	}

	wg.Wait()
}

// enqueueRelayActivity enqueues a relay activity for a specific inbox.
func enqueueRelayActivity(inboxURL string, activityID string) {
	job := &tasks.Signature{
		Name:       "relay-v2",
		RetryCount: 0,
		Args: []tasks.Arg{
			{
				Name:  "inboxURL",
				Type:  "string",
				Value: inboxURL,
			},
			{
				Name:  "activityID",
				Type:  "string",
				Value: activityID,
			},
		},
	}
	_, err := MachineryServer.SendTask(job)
	if err != nil {
		logrus.Error(err)
	}
}

// enqueueActivityForSubscribersAndFollowers enqueues an activity for all subscribers and followers.
func enqueueActivityForSubscribersAndFollowers(body []byte) {
	activityID := uuid.New()
	remainCount := len(RelayState.SubscribersAndFollowers)

	if remainCount < 1 {
		logrus.Debug("No subscribers or followers to send activity to")
		return
	}

	pushActivityScript := "redis.call('HSET',KEYS[1], 'body', ARGV[1], 'remain_count', ARGV[2]); redis.call('EXPIRE', KEYS[1], ARGV[3]);"
	RelayState.RedisClient.Eval(context.TODO(), pushActivityScript, []string{"relay:activity:" + activityID.String()}, body, remainCount, 2*60).Result()

	for _, subscription := range RelayState.SubscribersAndFollowers {
		enqueueRelayActivity(subscription.InboxURL, activityID.String())
	}

	logrus.Debugf("Enqueued activity %s for %d destinations", activityID.String(), remainCount)
}

// createAnnounceActivity creates an Announce activity for a given note URL.
func createAnnounceActivity(noteURL string) ([]byte, error) {
	announce := models.NewActivityPubActivity(
		RelayActor,
		[]string{"https://www.w3.org/ns/activitystreams#Public"},
		noteURL,
		"Announce",
	)

	jsonData, err := json.Marshal(&announce)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal announce activity: %w", err)
	}

	return jsonData, nil
}

// buildNoteURL constructs the ActivityPub Note URL for a Misskey note.
func buildNoteURL(host string, noteID string) string {
	u := &url.URL{
		Scheme: "https",
		Host:   host,
		Path:   "/notes/" + noteID,
	}
	return u.String()
}
