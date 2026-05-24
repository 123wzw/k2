package service

import (
	"fmt"
	"log"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type RemoteMQTTClient struct {
	client mqtt.Client
	cfg    *RemoteMQTTConfig
}

func NewRemoteMQTTClient(cfg *RemoteMQTTConfig) *RemoteMQTTClient {
	return &RemoteMQTTClient{
		cfg: cfg,
	}
}

func (m *RemoteMQTTClient) Connect() error {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(m.cfg.Broker)
	opts.SetClientID(m.cfg.ClientID)
	if m.cfg.Username != "" {
		opts.SetUsername(m.cfg.Username)
		opts.SetPassword(m.cfg.Password)
	}

	opts.OnConnect = func(client mqtt.Client) {
		log.Println("Remote MQTT connected")
	}

	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		log.Printf("Remote MQTT connection lost: %v", err)
	}

	m.client = mqtt.NewClient(opts)

	token := m.client.Connect()
	if token.Wait() && token.Error() != nil {
		return fmt.Errorf("remote MQTT connect failed: %w", token.Error())
	}

	return nil
}

func (m *RemoteMQTTClient) Publish(topic string, payload []byte) error {
	if m.client == nil || !m.client.IsConnected() {
		return fmt.Errorf("remote MQTT client not connected")
	}

	token := m.client.Publish(topic, m.cfg.QoS, false, payload)
	if token.Wait() && token.Error() != nil {
		return fmt.Errorf("failed to publish message: %w", token.Error())
	}

	log.Printf("Forwarded message to remote MQTT: topic=%s", topic)
	return nil
}

func (m *RemoteMQTTClient) PublishWithRetry(topic string, payload []byte, maxRetries int) (int, error) {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		err := m.Publish(topic, payload)
		if err == nil {
			return i + 1, nil
		}
		lastErr = err
		log.Printf("Publish attempt %d failed: %v", i+1, err)
	}
	return maxRetries, fmt.Errorf("failed after %d retries: %w", maxRetries, lastErr)
}

func (m *RemoteMQTTClient) Disconnect() {
	if m.client != nil && m.client.IsConnected() {
		m.client.Disconnect(250)
		log.Println("Remote MQTT disconnected")
	}
}
