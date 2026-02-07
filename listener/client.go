package listener

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

const (
	// Channel name for local timeline
	channelLocalTimeline = "localTimeline"

	// Reconnection settings
	initialReconnectDelay = 1 * time.Second
	maxReconnectDelay     = 60 * time.Second
	reconnectMultiplier   = 2.0

	// WebSocket settings
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = (pongWait * 9) / 10
)

// MisskeyClient handles WebSocket connection to a Misskey instance.
type MisskeyClient struct {
	host           string
	token          string
	conn           *websocket.Conn
	reconnectDelay time.Duration
	channelID      string
}

// NewMisskeyClient creates a new Misskey WebSocket client.
func NewMisskeyClient(host string, token string) *MisskeyClient {
	return &MisskeyClient{
		host:           host,
		token:          token,
		reconnectDelay: initialReconnectDelay,
		channelID:      uuid.New().String(),
	}
}

// Run starts the client's main loop with automatic reconnection.
func (c *MisskeyClient) Run() {
	for {
		err := c.connectAndListen()
		if err != nil {
			logrus.Errorf("[%s] Connection error: %v", c.host, err)
		}

		logrus.Infof("[%s] Reconnecting in %v...", c.host, c.reconnectDelay)
		time.Sleep(c.reconnectDelay)

		// Exponential backoff
		c.reconnectDelay = time.Duration(
			math.Min(
				float64(c.reconnectDelay)*reconnectMultiplier,
				float64(maxReconnectDelay),
			),
		)
	}
}

// connectAndListen establishes a WebSocket connection and listens for messages.
func (c *MisskeyClient) connectAndListen() error {
	// Build WebSocket URL
	wsURL := c.buildWebSocketURL()
	logrus.Infof("[%s] Connecting to %s", c.host, wsURL)

	// Establish connection
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	c.conn = conn
	defer c.conn.Close()

	// Reset reconnect delay on successful connection
	c.reconnectDelay = initialReconnectDelay
	logrus.Infof("[%s] Connected to wss://%s/streaming", c.host, c.host)

	// Subscribe to localTimeline channel
	err = c.subscribeToChannel()
	if err != nil {
		return fmt.Errorf("failed to subscribe to channel: %w", err)
	}

	// Start ping ticker
	pingTicker := time.NewTicker(pingPeriod)
	defer pingTicker.Stop()

	// Set up pong handler
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	c.conn.SetReadDeadline(time.Now().Add(pongWait))

	// Message read loop
	errChan := make(chan error, 1)
	go func() {
		for {
			_, message, err := c.conn.ReadMessage()
			if err != nil {
				errChan <- err
				return
			}
			c.handleMessage(message)
		}
	}()

	// Main loop: handle ping and errors
	for {
		select {
		case err := <-errChan:
			return fmt.Errorf("read error: %w", err)
		case <-pingTicker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return fmt.Errorf("ping error: %w", err)
			}
		}
	}
}

// buildWebSocketURL constructs the WebSocket URL for the Misskey streaming API.
func (c *MisskeyClient) buildWebSocketURL() string {
	u := &url.URL{
		Scheme: "wss",
		Host:   c.host,
		Path:   "/streaming",
	}

	if c.token != "" {
		q := u.Query()
		q.Set("i", c.token)
		u.RawQuery = q.Encode()
	}

	return u.String()
}

// subscribeToChannel sends a connect message to subscribe to localTimeline.
func (c *MisskeyClient) subscribeToChannel() error {
	connectMsg := map[string]interface{}{
		"type": "connect",
		"body": map[string]interface{}{
			"channel": channelLocalTimeline,
			"id":      c.channelID,
			"params": map[string]interface{}{
				"withRenotes":  true,
				"withReplies":  true,
				"withBots":     true,
				"withLocalOnly": false,
			},
		},
	}

	c.conn.SetWriteDeadline(time.Now().Add(writeWait))
	err := c.conn.WriteJSON(connectMsg)
	if err != nil {
		return err
	}

	logrus.Infof("[%s] Subscribed to %s channel", c.host, channelLocalTimeline)
	return nil
}

// handleMessage processes incoming WebSocket messages.
func (c *MisskeyClient) handleMessage(message []byte) {
	var msg StreamMessage
	err := json.Unmarshal(message, &msg)
	if err != nil {
		logrus.Debugf("[%s] Failed to parse message: %v", c.host, err)
		return
	}

	// Only process channel messages
	if msg.Type != "channel" {
		return
	}

	// Only process note events from our subscribed channel
	if msg.Body.ID != c.channelID || msg.Body.Type != "note" {
		return
	}

	// Extract note ID
	noteBody, ok := msg.Body.Body.(map[string]interface{})
	if !ok {
		logrus.Debugf("[%s] Failed to extract note body", c.host)
		return
	}

	noteID, ok := noteBody["id"].(string)
	if !ok {
		logrus.Debugf("[%s] Note missing id field", c.host)
		return
	}

	// Check visibility - only relay public notes
	visibility, _ := noteBody["visibility"].(string)
	if visibility != "public" {
		logrus.Debugf("[%s] Skipping non-public note: %s", c.host, noteID)
		return
	}

	// Check if it's a local-only note
	if localOnly, ok := noteBody["localOnly"].(bool); ok && localOnly {
		logrus.Debugf("[%s] Skipping local-only note: %s", c.host, noteID)
		return
	}

	// Build note URL and create Announce activity
	noteURL := buildNoteURL(c.host, noteID)
	logrus.Infof("[%s] Received note: %s", c.host, noteURL)

	// Create and enqueue Announce activity
	activityJSON, err := createAnnounceActivity(noteURL)
	if err != nil {
		logrus.Errorf("[%s] Failed to create announce activity: %v", c.host, err)
		return
	}

	enqueueActivityForSubscribersAndFollowers(activityJSON)
	logrus.Infof("[%s] Enqueued activity for note: %s", c.host, noteURL)
}

// StreamMessage represents a message from Misskey streaming API.
type StreamMessage struct {
	Type string            `json:"type"`
	Body StreamMessageBody `json:"body"`
}

// StreamMessageBody represents the body of a stream message.
type StreamMessageBody struct {
	ID   string      `json:"id"`
	Type string      `json:"type"`
	Body interface{} `json:"body"`
}
