package main

import (
	"flag"
	"log"

	"mqtt-bridge/internal/service"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to configuration file")
	flag.Parse()

	log.Println("Loading configuration...")
	cfg, err := service.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	log.Println("Creating bridge service...")
	bridge, err := service.NewBridgeService(cfg)
	if err != nil {
		log.Fatalf("Failed to create bridge service: %v", err)
	}

	log.Println("Starting bridge service...")
	if err := bridge.Start(); err != nil {
		log.Fatalf("Failed to start bridge service: %v", err)
	}
}
