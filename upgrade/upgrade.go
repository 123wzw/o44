package upgrade

import (
	"fmt"
	"os"
	"sync"
	"time"

	"raft-device-upgrade/config"
	"raft-device-upgrade/device"
	"raft-device-upgrade/raft"
	"raft-device-upgrade/transport"
)

type UpgradeManager struct {
	cfg          *config.Config
	registry     *device.Registry
	raftNode     *raft.RaftNode
	tcpServer    *transport.TCPServer
	fileTransfer *FileTransfer
	deltaManager *IncrementalUpgradeManager

	upgradeInProgress bool
	currentUpgrade    *UpgradeInfo
	mu                sync.Mutex

	stopCh   chan struct{}
	stopOnce sync.Once
}

type UpgradeInfo struct {
	Version         string
	OldVersion      string
	FilePath        string
	OldFilePath     string
	Checksum        string
	TotalChunks     int
	StartTime       time.Time
	TargetDevices   []string
	Progress        map[string]*UpgradeProgress
	Mode            UpgradeMode
	DiffInfo        *DiffInfo
}

type UpgradeProgress struct {
	DeviceID     string
	Status       string
	ChunksDone   int
	TotalChunks  int
	LastUpdate   time.Time
	Error        string
}

func NewUpgradeManager(cfg *config.Config, registry *device.Registry,
	raftNode *raft.RaftNode, tcpServer *transport.TCPServer) *UpgradeManager {

	fileTransfer := NewFileTransfer(cfg, registry, tcpServer, raftNode)
	deltaManager := NewIncrementalUpgradeManager()

	return &UpgradeManager{
		cfg:          cfg,
		registry:     registry,
		raftNode:     raftNode,
		tcpServer:    tcpServer,
		fileTransfer: fileTransfer,
		deltaManager: deltaManager,
		stopCh:       make(chan struct{}),
	}
}

func (um *UpgradeManager) Start() {
	go um.watchLeaderChanges()
}

func (um *UpgradeManager) watchLeaderChanges() {
	for {
		select {
		case <-um.raftNode.RoleChangeChan():
			if um.raftNode.IsUpgradeLeader() {
				fmt.Println("This node is now the Upgrade Leader")
			} else {
				fmt.Println("This node is no longer the Upgrade Leader")
			}
		case <-um.stopCh:
			return
		}
	}
}

func (um *UpgradeManager) StartUpgradeAll(version, filePath string) error {
	um.mu.Lock()
	defer um.mu.Unlock()

	if !um.raftNode.IsUpgradeLeader() {
		return fmt.Errorf("only upgrade leader can start upgrades, current leader: %s",
			um.raftNode.GetLeaderID())
	}

	if um.upgradeInProgress {
		return fmt.Errorf("upgrade already in progress")
	}

	session, err := um.fileTransfer.PrepareUpgradePackage(version, filePath)
	if err != nil {
		return err
	}

	devices := um.registry.GetOnlineDevices(um.cfg.HeartbeatInterval * 3)
	targetDevices := make([]string, 0, len(devices))
	progress := make(map[string]*UpgradeProgress)

	for _, dev := range devices {
		info := dev.GetInfo()
		if info.DeviceID == um.raftNode.GetLeaderID() {
			continue
		}
		targetDevices = append(targetDevices, info.DeviceID)
		progress[info.DeviceID] = &UpgradeProgress{
			DeviceID:    info.DeviceID,
			Status:      "PENDING",
			TotalChunks: session.TotalChunks,
			LastUpdate:  time.Now(),
		}
	}

	um.currentUpgrade = &UpgradeInfo{
		Version:       version,
		FilePath:      filePath,
		Checksum:      session.Checksum,
		TotalChunks:   session.TotalChunks,
		StartTime:     time.Now(),
		TargetDevices: targetDevices,
		Progress:      progress,
	}
	um.upgradeInProgress = true

	go um.executeUpgrade()

	return nil
}

func (um *UpgradeManager) executeUpgrade() {
	um.mu.Lock()
	version := um.currentUpgrade.Version
	filePath := um.currentUpgrade.FilePath
	targetDevices := make([]string, len(um.currentUpgrade.TargetDevices))
	copy(targetDevices, um.currentUpgrade.TargetDevices)
	um.mu.Unlock()

	for _, deviceID := range targetDevices {
		go um.upgradeDevice(deviceID, version, filePath)
	}
}

func (um *UpgradeManager) upgradeDevice(deviceID, version, filePath string) {
	um.mu.Lock()
	progress, exists := um.currentUpgrade.Progress[deviceID]
	if !exists {
		um.mu.Unlock()
		return
	}
	totalChunks := progress.TotalChunks
	progress.Status = "STARTING"
	progress.LastUpdate = time.Now()
	um.mu.Unlock()

	err := um.fileTransfer.StartUpgrade(deviceID, version, filePath)
	if err != nil {
		um.mu.Lock()
		if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
			p.Status = "FAILED"
			p.Error = err.Error()
			p.LastUpdate = time.Now()
		}
		um.mu.Unlock()
		return
	}

	um.mu.Lock()
	if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
		p.Status = "IN_PROGRESS"
		p.LastUpdate = time.Now()
	}
	um.mu.Unlock()

	for i := 0; i < totalChunks; i++ {
		err := um.fileTransfer.SendChunk(deviceID, i)
		if err != nil {
			um.mu.Lock()
			if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
				p.Status = "FAILED"
				p.Error = fmt.Sprintf("failed to send chunk %d: %v", i, err)
				p.LastUpdate = time.Now()
			}
			um.mu.Unlock()
			um.fileTransfer.FailTransfer(deviceID, err.Error())
			return
		}
		um.mu.Lock()
		if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
			p.ChunksDone = i + 1
			p.LastUpdate = time.Now()
		}
		um.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}

	um.mu.Lock()
	if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
		p.Status = "COMPLETED"
		p.LastUpdate = time.Now()
	}
	um.mu.Unlock()
	um.fileTransfer.CompleteTransfer(deviceID)

	fmt.Printf("Upgrade completed for device %s\n", deviceID)
}

func (um *UpgradeManager) HandleChunkRequest(deviceID string, request ChunkRequest) error {
	return um.fileTransfer.HandleChunkRequest(deviceID, request)
}

func (um *UpgradeManager) GetUpgradeStatus() *UpgradeInfo {
	um.mu.Lock()
	defer um.mu.Unlock()

	if !um.upgradeInProgress || um.currentUpgrade == nil {
		return nil
	}

	info := *um.currentUpgrade
	info.Progress = make(map[string]*UpgradeProgress)
	for k, v := range um.currentUpgrade.Progress {
		progressCopy := *v
		info.Progress[k] = &progressCopy
	}

	return &info
}

func (um *UpgradeManager) GetDeviceUpgradeProgress(deviceID string) (*UpgradeProgress, bool) {
	um.mu.Lock()
	defer um.mu.Unlock()

	if !um.upgradeInProgress || um.currentUpgrade == nil {
		return nil, false
	}

	progress, exists := um.currentUpgrade.Progress[deviceID]
	if !exists {
		return nil, false
	}

	progressCopy := *progress
	return &progressCopy, true
}

func (um *UpgradeManager) IsUpgradeLeader() bool {
	return um.raftNode.IsUpgradeLeader()
}

func (um *UpgradeManager) GetLeaderID() string {
	return um.raftNode.GetLeaderID()
}

func (um *UpgradeManager) Stop() {
	um.stopOnce.Do(func() {
		close(um.stopCh)
	})
}

func (um *UpgradeManager) StartIncrementalUpgradeAll(oldVersion, newVersion, oldFilePath, newFilePath string) error {
	um.mu.Lock()
	defer um.mu.Unlock()

	if !um.raftNode.IsUpgradeLeader() {
		return fmt.Errorf("only upgrade leader can start upgrades, current leader: %s",
			um.raftNode.GetLeaderID())
	}

	if um.upgradeInProgress {
		return fmt.Errorf("upgrade already in progress")
	}

	devices := um.registry.GetOnlineDevices(um.cfg.HeartbeatInterval * 3)
	if len(devices) == 0 {
		return fmt.Errorf("no online devices")
	}

	targetDevices := make([]string, 0)
	progress := make(map[string]*UpgradeProgress)

	for _, dev := range devices {
		info := dev.GetInfo()
		if info.DeviceID == um.raftNode.GetLeaderID() {
			continue
		}
		targetDevices = append(targetDevices, info.DeviceID)
		progress[info.DeviceID] = &UpgradeProgress{
			DeviceID:   info.DeviceID,
			Status:     "PREPARING_DIFF",
			LastUpdate: time.Now(),
		}
	}

	if len(targetDevices) == 0 {
		return fmt.Errorf("no target devices for upgrade")
	}

	var sampleSession *DeltaUpgradeSession
	for _, deviceID := range targetDevices {
		session, err := um.deltaManager.PrepareIncrementalUpgrade(
			deviceID, oldVersion, newVersion, oldFilePath, newFilePath)
		if err != nil {
			return fmt.Errorf("prepare incremental upgrade for %s failed: %v", deviceID, err)
		}
		if sampleSession == nil {
			sampleSession = session
		}
		progress[deviceID].TotalChunks = session.TotalChunks
	}

	um.currentUpgrade = &UpgradeInfo{
		Version:       newVersion,
		OldVersion:    oldVersion,
		FilePath:      newFilePath,
		OldFilePath:   oldFilePath,
		Checksum:      sampleSession.NewChecksum,
		TotalChunks:   sampleSession.TotalChunks,
		StartTime:     time.Now(),
		TargetDevices: targetDevices,
		Progress:      progress,
		Mode:          ModeIncremental,
		DiffInfo:      sampleSession.DiffInfo,
	}
	um.upgradeInProgress = true

	go um.executeIncrementalUpgrade()

	return nil
}

func (um *UpgradeManager) executeIncrementalUpgrade() {
	um.mu.Lock()
	oldVersion := um.currentUpgrade.OldVersion
	newVersion := um.currentUpgrade.Version
	oldFilePath := um.currentUpgrade.OldFilePath
	newFilePath := um.currentUpgrade.FilePath
	targetDevices := make([]string, len(um.currentUpgrade.TargetDevices))
	copy(targetDevices, um.currentUpgrade.TargetDevices)
	mode := um.currentUpgrade.Mode
	diffInfo := um.currentUpgrade.DiffInfo
	um.mu.Unlock()

	fmt.Printf("Starting incremental upgrade: %s -> %s\n", oldVersion, newVersion)
	if diffInfo != nil {
		fmt.Printf("  Old size: %d bytes, New size: %d bytes, Diff size: %d bytes\n",
			diffInfo.OldSize, diffInfo.NewSize, diffInfo.DiffSize)
		fmt.Printf("  Compression ratio: %.2f%%\n", diffInfo.CompressionRatio*100)
	}

	for _, deviceID := range targetDevices {
		go um.upgradeDeviceIncremental(deviceID, oldVersion, newVersion, oldFilePath, newFilePath, mode)
	}
}

func (um *UpgradeManager) upgradeDeviceIncremental(deviceID, oldVersion, newVersion, oldFilePath, newFilePath string, mode UpgradeMode) {
	um.mu.Lock()
	progress, exists := um.currentUpgrade.Progress[deviceID]
	if !exists {
		um.mu.Unlock()
		return
	}
	totalChunks := progress.TotalChunks
	progress.Status = "STARTING"
	progress.LastUpdate = time.Now()
	um.mu.Unlock()

	if mode == ModeIncremental {
		fmt.Printf("Sending incremental upgrade to device %s (%d chunks)\n", deviceID, totalChunks)

		for i := 0; i < totalChunks; i++ {
			chunk, err := um.deltaManager.GetDiffChunk(deviceID, i, 65536)
			if err != nil {
				um.mu.Lock()
				if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
					p.Status = "FAILED"
					p.Error = fmt.Sprintf("failed to get diff chunk %d: %v", i, err)
					p.LastUpdate = time.Now()
				}
				um.mu.Unlock()
				um.deltaManager.FailSession(deviceID, err.Error())
				return
			}

			if err := um.tcpServer.SendToDevice(deviceID, transport.MsgDiffChunkResponse, chunk); err != nil {
				um.mu.Lock()
				if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
					p.Status = "FAILED"
					p.Error = fmt.Sprintf("failed to send chunk %d: %v", i, err)
					p.LastUpdate = time.Now()
				}
				um.mu.Unlock()
				um.deltaManager.FailSession(deviceID, err.Error())
				return
			}

			um.deltaManager.AcknowledgeChunk(deviceID, i)

			um.mu.Lock()
			if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
				p.ChunksDone = i + 1
				p.LastUpdate = time.Now()
			}
			um.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}

		um.mu.Lock()
		if p, ok := um.currentUpgrade.Progress[deviceID]; ok {
			p.Status = "COMPLETED"
			p.LastUpdate = time.Now()
		}
		um.mu.Unlock()
		um.deltaManager.CompleteSession(deviceID)

		fmt.Printf("Incremental upgrade completed for device %s\n", deviceID)
	} else {
		um.upgradeDevice(deviceID, newVersion, newFilePath)
	}
}

func (um *UpgradeManager) StartIncrementalUpgradeAuto(oldVersion, newVersion, oldFilePath, newFilePath string) (*UpgradeInfo, error) {
	oldData, err := os.ReadFile(oldFilePath)
	if err != nil {
		return nil, fmt.Errorf("read old file failed: %v", err)
	}

	newData, err := os.ReadFile(newFilePath)
	if err != nil {
		return nil, fmt.Errorf("read new file failed: %v", err)
	}

	diffData, diffInfo, err := GenerateDiff(oldData, newData, oldVersion, newVersion)
	if err != nil {
		return nil, fmt.Errorf("generate diff failed: %v", err)
	}

	useIncremental := ShouldUseIncremental(int64(len(oldData)), int64(len(newData)), int64(len(diffData)))

	if useIncremental {
		fmt.Printf("Auto-selected INCREMENTAL upgrade mode (diff ratio: %.2f%%)\n", diffInfo.CompressionRatio*100)
		err = um.StartIncrementalUpgradeAll(oldVersion, newVersion, oldFilePath, newFilePath)
	} else {
		fmt.Printf("Auto-selected FULL upgrade mode (diff ratio: %.2f%%)\n", diffInfo.CompressionRatio*100)
		err = um.StartUpgradeAll(newVersion, newFilePath)
	}

	if err != nil {
		return nil, err
	}

	return um.GetUpgradeStatus(), nil
}

func (um *UpgradeManager) GetDeltaManager() *IncrementalUpgradeManager {
	return um.deltaManager
}
