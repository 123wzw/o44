package raft

import (
	"encoding/json"
	"fmt"
	"sync"
)

type UpgradeCommand struct {
	DeviceID   string `json:"device_id"`
	Version    string `json:"version"`
	Status     string `json:"status"`
	Checksum   string `json:"checksum"`
	Timestamp  int64  `json:"timestamp"`
}

type StateMachine struct {
	mu          sync.RWMutex
	deviceState map[string]*DeviceUpgradeState
	applyCh     chan LogEntry
}

type DeviceUpgradeState struct {
	DeviceID       string
	CurrentVersion string
	TargetVersion  string
	UpgradeStatus  string
	LastChecksum   string
	LastUpdate     int64
}

func NewStateMachine() *StateMachine {
	sm := &StateMachine{
		deviceState: make(map[string]*DeviceUpgradeState),
		applyCh:     make(chan LogEntry, 1024),
	}
	go sm.applyLoop()
	return sm
}

func (sm *StateMachine) Apply(entry LogEntry) error {
	sm.applyCh <- entry
	return nil
}

func (sm *StateMachine) applyLoop() {
	for entry := range sm.applyCh {
		sm.applyEntry(entry)
	}
}

func (sm *StateMachine) applyEntry(entry LogEntry) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	var cmd UpgradeCommand
	if err := json.Unmarshal(entry.Data, &cmd); err != nil {
		fmt.Printf("Failed to unmarshal command: %v\n", err)
		return
	}

	state, exists := sm.deviceState[cmd.DeviceID]
	if !exists {
		state = &DeviceUpgradeState{
			DeviceID: cmd.DeviceID,
		}
		sm.deviceState[cmd.DeviceID] = state
	}

	switch entry.Command {
	case "REGISTER_DEVICE":
		state.CurrentVersion = cmd.Version
		state.UpgradeStatus = "REGISTERED"
	case "START_UPGRADE":
		state.TargetVersion = cmd.Version
		state.UpgradeStatus = "IN_PROGRESS"
		state.LastChecksum = cmd.Checksum
	case "UPGRADE_COMPLETE":
		state.CurrentVersion = cmd.Version
		state.UpgradeStatus = "COMPLETED"
	case "UPGRADE_FAILED":
		state.UpgradeStatus = "FAILED"
	}

	state.LastUpdate = cmd.Timestamp
}

func (sm *StateMachine) GetDeviceState(deviceID string) (*DeviceUpgradeState, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	state, exists := sm.deviceState[deviceID]
	if !exists {
		return nil, false
	}
	copyState := *state
	return &copyState, true
}

func (sm *StateMachine) GetAllDeviceStates() map[string]DeviceUpgradeState {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	result := make(map[string]DeviceUpgradeState)
	for k, v := range sm.deviceState {
		result[k] = *v
	}
	return result
}
