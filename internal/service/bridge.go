package service

import (
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
)

type BridgeService struct {
	cfg        *Config
	luaEngine  *LuaEngine
	localMQTT  *LocalMQTTClient
	remoteMQTT *RemoteMQTTClient
	postgres   *PostgresClient
	redis      *RedisClient
	httpServer *HTTPServer
	watcher    *fsnotify.Watcher
	reloadChan chan struct{}
}

func NewBridgeService(cfg *Config) (*BridgeService, error) {
	luaEngine, err := NewLuaEngine(cfg.RuleScript)
	if err != nil {
		return nil, err
	}

	redis := NewRedisClient(&cfg.Redis)
	remoteMQTT := NewRemoteMQTTClient(&cfg.RemoteMQTT)
	httpServer := NewHTTPServer(&cfg.HTTP, redis, remoteMQTT)

	return &BridgeService{
		cfg:        cfg,
		luaEngine:  luaEngine,
		localMQTT:  NewLocalMQTTClient(&cfg.LocalMQTT, nil),
		remoteMQTT: remoteMQTT,
		postgres:   NewPostgresClient(&cfg.PostgreSQL),
		redis:      redis,
		httpServer: httpServer,
		reloadChan: make(chan struct{}),
	}, nil
}

func (b *BridgeService) Start() error {
	b.localMQTT.handler = b.handleMessage

	if err := b.postgres.Connect(); err != nil {
		log.Printf("Warning: failed to connect to PostgreSQL: %v", err)
	}

	if err := b.redis.Connect(); err != nil {
		log.Printf("Warning: failed to connect to Redis: %v", err)
	}

	if err := b.remoteMQTT.Connect(); err != nil {
		log.Printf("Warning: failed to connect to remote MQTT: %v", err)
	}

	if err := b.localMQTT.Connect(); err != nil {
		return err
	}

	if err := b.httpServer.Start(); err != nil {
		log.Printf("Warning: failed to start HTTP server: %v", err)
	}

	if b.cfg.RuleScriptReload && b.cfg.RuleScriptPath != "" {
		if err := b.startFileWatcher(); err != nil {
			log.Printf("Warning: failed to start file watcher: %v", err)
		}
	}

	log.Println("Bridge service started")
	b.waitForShutdown()

	return nil
}

func (b *BridgeService) startFileWatcher() error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	b.watcher = watcher

	absPath, err := filepath.Abs(b.cfg.RuleScriptPath)
	if err != nil {
		return err
	}

	dir := filepath.Dir(absPath)
	if err := watcher.Add(dir); err != nil {
		return err
	}

	go b.watchFileChanges(absPath)

	log.Printf("Started watching Lua script: %s", absPath)
	return nil
}

func (b *BridgeService) watchFileChanges(targetFile string) {
	var debounceTimer *time.Timer

	for {
		select {
		case event, ok := <-b.watcher.Events:
			if !ok {
				return
			}

			absEventPath, err := filepath.Abs(event.Name)
			if err != nil {
				continue
			}

			if absEventPath != targetFile {
				continue
			}

			if event.Has(fsnotify.Write) || event.Has(fsnotify.Create) || event.Has(fsnotify.Rename) {
				if debounceTimer != nil {
					debounceTimer.Stop()
				}

				debounceTimer = time.AfterFunc(200*time.Millisecond, func() {
					log.Printf("Lua script changed, reloading: %s", event.Name)
					b.reloadLuaScript()
				})
			}

		case err, ok := <-b.watcher.Errors:
			if !ok {
				return
			}
			log.Printf("File watcher error: %v", err)

		case <-b.reloadChan:
			return
		}
	}
}

func (b *BridgeService) reloadLuaScript() {
	script, err := LoadLuaScript(b.cfg.RuleScriptPath)
	if err != nil {
		log.Printf("Error loading new Lua script: %v", err)
		return
	}

	if err := b.luaEngine.Reload(script); err != nil {
		log.Printf("Error reloading Lua engine: %v", err)
		return
	}

	log.Println("Lua script reloaded successfully")
}

func (b *BridgeService) handleMessage(topic string, payload []byte) {
	log.Printf("Received message: topic=%s, payload=%s", topic, string(payload))

	result, err := b.luaEngine.Execute(topic, payload)
	if err != nil {
		log.Printf("Error executing rule script: %v", err)
		result = &RuleResult{Action: ActionForward, TargetTopic: topic}
	}

	log.Printf("Rule decision: action=%s, target_topic=%s", result.Action, result.TargetTopic)

	switch result.Action {
	case ActionForward:
		b.forwardToRemote(result.TargetTopic, payload)
	case ActionDatabase:
		b.insertToDatabase(topic, payload)
	case ActionBoth:
		b.forwardToRemote(result.TargetTopic, payload)
		b.insertToDatabase(topic, payload)
	}
}

func (b *BridgeService) forwardToRemote(topic string, payload []byte) {
	if topic == "" {
		return
	}

	retries, err := b.remoteMQTT.PublishWithRetry(topic, payload, MaxRetries)
	if err != nil {
		log.Printf("Error forwarding to remote MQTT after %d retries: %v", retries, err)
		if b.redis != nil {
			if dlqErr := b.redis.AddToDLQ(topic, payload, retries, err.Error()); dlqErr != nil {
				log.Printf("Error adding message to DLQ: %v", dlqErr)
			}
		}
	}
}

func (b *BridgeService) insertToDatabase(topic string, payload []byte) {
	if err := b.postgres.Insert(topic, payload); err != nil {
		log.Printf("Error inserting to PostgreSQL: %v", err)
	}
}

func (b *BridgeService) waitForShutdown() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	log.Println("Shutting down...")

	close(b.reloadChan)
	if b.watcher != nil {
		b.watcher.Close()
	}

	if b.httpServer != nil {
		b.httpServer.Stop()
	}

	b.localMQTT.Disconnect()
	b.remoteMQTT.Disconnect()
	b.postgres.Disconnect()
	b.redis.Disconnect()
	b.luaEngine.Close()

	log.Println("Bridge service stopped")
}
