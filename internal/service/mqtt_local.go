package service

import (
	"fmt"
	"log"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type MessageHandler func(topic string, payload []byte)

type LocalMQTTClient struct {
	client  mqtt.Client
	cfg     *LocalMQTTConfig
	handler MessageHandler
}

func NewLocalMQTTClient(cfg *LocalMQTTConfig, handler MessageHandler) *LocalMQTTClient {
	return &LocalMQTTClient{
		cfg:     cfg,
		handler: handler,
	}
}

func (m *LocalMQTTClient) Connect() error {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(m.cfg.Broker)
	opts.SetClientID(m.cfg.ClientID)
	if m.cfg.Username != "" {
		opts.SetUsername(m.cfg.Username)
		opts.SetPassword(m.cfg.Password)
	}

	opts.OnConnect = func(client mqtt.Client) {
		log.Println("Local MQTT connected")
		token := client.Subscribe(m.cfg.Topic, m.cfg.QoS, m.onMessage)
		if token.Wait() && token.Error() != nil {
			log.Printf("Failed to subscribe to %s: %v", m.cfg.Topic, token.Error())
		} else {
			log.Printf("Subscribed to %s", m.cfg.Topic)
		}
	}

	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		log.Printf("Local MQTT connection lost: %v", err)
	}

	m.client = mqtt.NewClient(opts)

	token := m.client.Connect()
	if token.Wait() && token.Error() != nil {
		return fmt.Errorf("local MQTT connect failed: %w", token.Error())
	}

	return nil
}

func (m *LocalMQTTClient) onMessage(client mqtt.Client, msg mqtt.Message) {
	if m.handler != nil {
		m.handler(msg.Topic(), msg.Payload())
	}
}

func (m *LocalMQTTClient) Disconnect() {
	if m.client != nil && m.client.IsConnected() {
		m.client.Disconnect(250)
		log.Println("Local MQTT disconnected")
	}
}
