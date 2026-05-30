package config

import (
	"time"
)

type Config struct {
	ServerAddr         string
	HeartbeatInterval  time.Duration
	ElectionTimeout    time.Duration
	LeaderTimeout      time.Duration
	DeviceHeartbeatTimeout time.Duration
	ChunkSize          int
	MaxRetries         int
	RaftDir            string
	UpgradeDir         string
}

func DefaultConfig() *Config {
	return &Config{
		ServerAddr:             ":8080",
		HeartbeatInterval:      200 * time.Millisecond,
		ElectionTimeout:        500 * time.Millisecond,
		LeaderTimeout:          1 * time.Second,
		DeviceHeartbeatTimeout: 5 * time.Second,
		ChunkSize:              64 * 1024,
		MaxRetries:             3,
		RaftDir:                "./raft",
		UpgradeDir:             "./upgrades",
	}
}
