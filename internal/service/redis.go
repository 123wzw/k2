package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	DLQKey      = "mqtt_bridge:dlq"
	MaxRetries  = 3
)

type DLQMessage struct {
	Topic     string    `json:"topic"`
	Payload   string    `json:"payload"`
	Retries   int       `json:"retries"`
	Timestamp time.Time `json:"timestamp"`
	Error     string    `json:"error,omitempty"`
}

type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type RedisClient struct {
	client *redis.Client
	cfg    *RedisConfig
	ctx    context.Context
}

func NewRedisClient(cfg *RedisConfig) *RedisClient {
	return &RedisClient{
		cfg: cfg,
		ctx: context.Background(),
	}
}

func (r *RedisClient) Connect() error {
	r.client = redis.NewClient(&redis.Options{
		Addr:     r.cfg.Addr,
		Password: r.cfg.Password,
		DB:       r.cfg.DB,
	})

	if err := r.client.Ping(r.ctx).Err(); err != nil {
		return fmt.Errorf("redis ping failed: %w", err)
	}

	log.Println("Redis connected")
	return nil
}

func (r *RedisClient) AddToDLQ(topic string, payload []byte, retries int, errMsg string) error {
	if r.client == nil {
		return fmt.Errorf("redis client not connected")
	}

	msg := DLQMessage{
		Topic:     topic,
		Payload:   string(payload),
		Retries:   retries,
		Timestamp: time.Now(),
		Error:     errMsg,
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal DLQ message: %w", err)
	}

	score := float64(time.Now().UnixNano())
	err = r.client.ZAdd(r.ctx, DLQKey, redis.Z{
		Score:  score,
		Member: data,
	}).Err()

	if err != nil {
		return fmt.Errorf("failed to add to DLQ: %w", err)
	}

	log.Printf("Message added to DLQ: topic=%s, retries=%d", topic, retries)
	return nil
}

func (r *RedisClient) GetDLQMessages(count int64) ([]DLQMessage, error) {
	if r.client == nil {
		return nil, fmt.Errorf("redis client not connected")
	}

	members, err := r.client.ZRange(r.ctx, DLQKey, 0, count-1).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get DLQ messages: %w", err)
	}

	var messages []DLQMessage
	for _, member := range members {
		var msg DLQMessage
		if err := json.Unmarshal([]byte(member), &msg); err != nil {
			log.Printf("Warning: failed to unmarshal DLQ message: %v", err)
			continue
		}
		messages = append(messages, msg)
	}

	return messages, nil
}

func (r *RedisClient) RemoveDLQMessage(msg DLQMessage) error {
	if r.client == nil {
		return fmt.Errorf("redis client not connected")
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal DLQ message: %w", err)
	}

	err = r.client.ZRem(r.ctx, DLQKey, data).Err()
	if err != nil {
		return fmt.Errorf("failed to remove from DLQ: %w", err)
	}

	return nil
}

func (r *RedisClient) DLQSize() (int64, error) {
	if r.client == nil {
		return 0, fmt.Errorf("redis client not connected")
	}

	return r.client.ZCard(r.ctx, DLQKey).Result()
}

func (r *RedisClient) Disconnect() {
	if r.client != nil {
		r.client.Close()
		log.Println("Redis disconnected")
	}
}
