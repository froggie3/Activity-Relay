package models

import (
	"context"
	"crypto/rsa"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"github.com/spf13/viper"
	"github.com/yukimochi/machinery-v1/v1"
	"github.com/yukimochi/machinery-v1/v1/config"
)

// ListenerSource represents a Misskey instance to listen to.
type ListenerSource struct {
	Host  string
	Token string
}

// RelayConfig contains valid configuration.
type RelayConfig struct {
	actorKey        *rsa.PrivateKey
	domain          *url.URL
	redisClient     *redis.Client
	redisURL        string
	serverBind      string
	serviceName     string
	serviceSummary  string
	serviceIconURL  *url.URL
	serviceImageURL *url.URL
	jobConcurrency  int
	listenerSources []ListenerSource
}

// NewRelayConfig create valid RelayConfig from viper configuration.
func NewRelayConfig() (*RelayConfig, error) {
	relayDomain := viper.GetString("RELAY_DOMAIN")
	if !strings.Contains(relayDomain, "://") {
		relayDomain = "https://" + relayDomain
	}
	domain, err := url.ParseRequestURI(relayDomain)
	if err != nil {
		return nil, errors.New("RELAY_DOMAIN: " + err.Error())
	}

	iconURL, err := url.ParseRequestURI(viper.GetString("RELAY_ICON"))
	if err != nil {
		logrus.Warn("RELAY_ICON: INVALID OR EMPTY. THIS COLUMN IS DISABLED.")
		iconURL = nil
	}

	imageURL, err := url.ParseRequestURI(viper.GetString("RELAY_IMAGE"))
	if err != nil {
		logrus.Warn("RELAY_IMAGE: INVALID OR EMPTY. THIS COLUMN IS DISABLED.")
		imageURL = nil
	}

	jobConcurrency := viper.GetInt("JOB_CONCURRENCY")
	if jobConcurrency < 1 {
		return nil, errors.New("JOB_CONCURRENCY IS 0 OR EMPTY. SHOULD BE SET MORE THAN 1")
	}

	privateKey, err := readPrivateKeyRSA(viper.GetString("ACTOR_PEM"))
	if err != nil {
		return nil, errors.New("ACTOR_PEM: " + err.Error())
	}

	redisURL := viper.GetString("REDIS_URL")
	redisOption, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, errors.New("REDIS_URL: " + err.Error())
	}
	redisClient := redis.NewClient(redisOption)
	err = redisClient.Ping(context.TODO()).Err()
	if err != nil {
		return nil, errors.New("REDIS_URL: " + err.Error())
	}

	serverBind := viper.GetString("RELAY_BIND")

	// Parse LISTENER configuration
	var listenerSources []ListenerSource
	listenerConfig := viper.Get("LISTENER")
	if listenerConfig != nil {
		if sources, ok := listenerConfig.([]interface{}); ok {
			for _, source := range sources {
				if sourceMap, ok := source.(map[string]interface{}); ok {
					ls := ListenerSource{}
					// Try both uppercase and lowercase keys (Viper normalizes keys to lowercase)
					if host, ok := sourceMap["HOST"].(string); ok {
						ls.Host = host
					} else if host, ok := sourceMap["host"].(string); ok {
						ls.Host = host
					}
					if token, ok := sourceMap["TOKEN"].(string); ok {
						ls.Token = token
					} else if token, ok := sourceMap["token"].(string); ok {
						ls.Token = token
					}
					if ls.Host != "" {
						listenerSources = append(listenerSources, ls)
					}
				}
			}
		}
	}

	return &RelayConfig{
		actorKey:        privateKey,
		domain:          domain,
		redisClient:     redisClient,
		redisURL:        redisURL,
		serverBind:      serverBind,
		serviceName:     viper.GetString("RELAY_SERVICENAME"),
		serviceSummary:  viper.GetString("RELAY_SUMMARY"),
		serviceIconURL:  iconURL,
		serviceImageURL: imageURL,
		jobConcurrency:  jobConcurrency,
		listenerSources: listenerSources,
	}, nil
}

// ServerBind is API Server's bind interface definition.
func (relayConfig *RelayConfig) ServerBind() string {
	return relayConfig.serverBind
}

// ServerHostname is API Server's hostname definition.
func (relayConfig *RelayConfig) ServerHostname() *url.URL {
	return relayConfig.domain
}

// ServerServiceName is API Server's servername definition.
func (relayConfig *RelayConfig) ServerServiceName() string {
	return relayConfig.serviceName
}

// JobConcurrency is API Worker's jobConcurrency definition.
func (relayConfig *RelayConfig) JobConcurrency() int {
	return relayConfig.jobConcurrency
}

// ActorKey is API Worker's HTTPSignature private key.
func (relayConfig *RelayConfig) ActorKey() *rsa.PrivateKey {
	return relayConfig.actorKey
}

// RedisClient is return redis client from RelayConfig.
func (relayConfig *RelayConfig) RedisClient() *redis.Client {
	return relayConfig.redisClient
}

// RedisURL is return redis URL from RelayConfig.
func (relayConfig *RelayConfig) RedisURL() string {
	return relayConfig.redisURL
}

// ListenerSources returns the configured Misskey sources for the listener.
func (relayConfig *RelayConfig) ListenerSources() []ListenerSource {
	return relayConfig.listenerSources
}

// DumpWelcomeMessage provide build and config information string.
func (relayConfig *RelayConfig) DumpWelcomeMessage(moduleName string, version string) string {
	return fmt.Sprintf(`Welcome to Activity-Relay %s - %s
 - Configuration
RELAY NAME      : %s
RELAY DOMAIN    : %s
REDIS URL       : %s
BIND ADDRESS    : %s
JOB_CONCURRENCY : %s
`, version, moduleName, relayConfig.serviceName, relayConfig.domain.Host, relayConfig.redisURL, relayConfig.serverBind, strconv.Itoa(relayConfig.jobConcurrency))
}

// NewMachineryServer create Redis backed Machinery Server from RelayConfig.
func NewMachineryServer(globalConfig *RelayConfig) (*machinery.Server, error) {
	cnf := &config.Config{
		Broker:          globalConfig.redisURL,
		DefaultQueue:    "relay",
		ResultBackend:   globalConfig.redisURL,
		ResultsExpireIn: 1,
	}
	newServer, err := machinery.NewServer(cnf)

	return newServer, err
}
