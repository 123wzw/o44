package device

import (
	"fmt"
	"sync"
	"time"
)

type HeartbeatMonitor struct {
	registry *Registry
	interval time.Duration
	timeout  time.Duration
	stopCh   chan struct{}
	stopOnce sync.Once
}

func NewHeartbeatMonitor(registry *Registry, interval, timeout time.Duration) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		registry: registry,
		interval: interval,
		timeout:  timeout,
		stopCh:   make(chan struct{}),
	}
}

func (hm *HeartbeatMonitor) Start() {
	ticker := time.NewTicker(hm.interval)
	defer ticker.Stop()

	for {
		select {
		case <-hm.stopCh:
			return
		case <-ticker.C:
			hm.checkHeartbeats()
		}
	}
}

func (hm *HeartbeatMonitor) checkHeartbeats() {
	devices := hm.registry.GetAllDevices()
	offlineDevices := make([]string, 0)

	for _, dev := range devices {
		info := dev.GetInfo()
		if !dev.IsOnline(hm.timeout) {
			dev.SetStatus("OFFLINE")
			offlineDevices = append(offlineDevices, info.DeviceID)
			fmt.Printf("Device %s is offline (last heartbeat: %v)\n",
				info.DeviceID, info.LastHeartbeat)
		}
	}

	for _, deviceID := range offlineDevices {
		hm.registry.Unregister(deviceID)
	}

	if len(offlineDevices) > 0 {
		fmt.Printf("Heartbeat check completed. Offline devices: %d\n", len(offlineDevices))
	}
}

func (hm *HeartbeatMonitor) Stop() {
	hm.stopOnce.Do(func() {
		close(hm.stopCh)
	})
}

func (hm *HeartbeatMonitor) GetOnlineCount() int {
	return len(hm.registry.GetOnlineDevices(hm.timeout))
}
