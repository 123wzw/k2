package service

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	_ "github.com/lib/pq"
)

type SensorData struct {
	Topic     string    `json:"-"`
	Type      string    `json:"type"`
	Value     float64   `json:"value"`
	Timestamp time.Time `json:"timestamp"`
	RawData   string    `json:"-"`
}

type PostgresClient struct {
	db  *sql.DB
	cfg *PostgreSQLConfig
}

func NewPostgresClient(cfg *PostgreSQLConfig) *PostgresClient {
	return &PostgresClient{
		cfg: cfg,
	}
}

func (p *PostgresClient) Connect() error {
	connStr := fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		p.cfg.Host, p.cfg.Port, p.cfg.User, p.cfg.Password, p.cfg.DBName, p.cfg.SSLMode,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return fmt.Errorf("failed to open postgres connection: %w", err)
	}

	if err := db.Ping(); err != nil {
		db.Close()
		return fmt.Errorf("failed to ping postgres: %w", err)
	}

	p.db = db

	if err := p.ensureTable(); err != nil {
		log.Printf("Warning: failed to ensure table exists: %v", err)
	}

	log.Println("PostgreSQL connected")
	return nil
}

func (p *PostgresClient) ensureTable() error {
	query := `
	CREATE TABLE IF NOT EXISTS sensor_data (
		id SERIAL PRIMARY KEY,
		topic TEXT NOT NULL,
		type TEXT,
		value DOUBLE PRECISION,
		raw_data TEXT NOT NULL,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	)
	`
	_, err := p.db.Exec(query)
	return err
}

func (p *PostgresClient) Insert(topic string, payload []byte) error {
	if p.db == nil {
		return fmt.Errorf("postgres client not connected")
	}

	var sensorData SensorData
	err := json.Unmarshal(payload, &sensorData)
	if err != nil {
		log.Printf("Warning: failed to parse payload as JSON, storing raw: %v", err)
		return p.insertRaw(topic, string(payload))
	}

	sensorData.Topic = topic
	sensorData.RawData = string(payload)

	query := `
	INSERT INTO sensor_data (topic, type, value, raw_data)
	VALUES ($1, $2, $3, $4)
	`

	_, err = p.db.Exec(query, sensorData.Topic, sensorData.Type, sensorData.Value, sensorData.RawData)
	if err != nil {
		return fmt.Errorf("failed to insert sensor data: %w", err)
	}

	log.Printf("Inserted sensor data to PostgreSQL: topic=%s, type=%s, value=%.2f", topic, sensorData.Type, sensorData.Value)
	return nil
}

func (p *PostgresClient) insertRaw(topic string, rawData string) error {
	query := `
	INSERT INTO sensor_data (topic, raw_data)
	VALUES ($1, $2)
	`

	_, err := p.db.Exec(query, topic, rawData)
	if err != nil {
		return fmt.Errorf("failed to insert raw data: %w", err)
	}

	log.Printf("Inserted raw data to PostgreSQL: topic=%s", topic)
	return nil
}

func (p *PostgresClient) Disconnect() {
	if p.db != nil {
		p.db.Close()
		log.Println("PostgreSQL disconnected")
	}
}
