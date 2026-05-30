package upgrade

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"raft-device-upgrade/config"
	"raft-device-upgrade/device"
	"raft-device-upgrade/raft"
	"raft-device-upgrade/transport"
)

type ChunkInfo struct {
	ChunkIndex int    `json:"chunk_index"`
	TotalChunks int   `json:"total_chunks"`
	Data       []byte `json:"data"`
	Checksum   string `json:"checksum"`
	Size       int    `json:"size"`
}

type ChunkRequest struct {
	DeviceID   string `json:"device_id"`
	ChunkIndex int    `json:"chunk_index"`
}

type FileTransfer struct {
	mu          sync.Mutex
	cfg         *config.Config
	registry    *device.Registry
	tcpServer   *transport.TCPServer
	raftNode    *raft.RaftNode
	activeTransfers map[string]*TransferSession
}

type TransferSession struct {
	DeviceID      string
	Version       string
	FilePath      string
	FileSize      int64
	TotalChunks   int
	ChunksSent    int
	Checksum      string
	StartTime     time.Time
	LastActivity  time.Time
	Completed     bool
	Failed        bool
	RetryCount    int
}

func NewFileTransfer(cfg *config.Config, registry *device.Registry,
	tcpServer *transport.TCPServer, raftNode *raft.RaftNode) *FileTransfer {
	return &FileTransfer{
		cfg:             cfg,
		registry:        registry,
		tcpServer:       tcpServer,
		raftNode:        raftNode,
		activeTransfers: make(map[string]*TransferSession),
	}
}

func (ft *FileTransfer) PrepareUpgradePackage(version, filePath string) (*TransferSession, error) {
	if err := os.MkdirAll(ft.cfg.UpgradeDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create upgrade directory: %v", err)
	}

	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to stat file: %v", err)
	}

	fileSize := fileInfo.Size()
	totalChunks := int((fileSize + int64(ft.cfg.ChunkSize) - 1) / int64(ft.cfg.ChunkSize))

	checksum, err := CalculateFileChecksum(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to calculate checksum: %v", err)
	}

	session := &TransferSession{
		Version:      version,
		FilePath:     filePath,
		FileSize:     fileSize,
		TotalChunks:  totalChunks,
		Checksum:     checksum,
		StartTime:    time.Now(),
		LastActivity: time.Now(),
	}

	return session, nil
}

func (ft *FileTransfer) StartUpgrade(deviceID, version, filePath string) error {
	if !ft.raftNode.IsUpgradeLeader() {
		return fmt.Errorf("not upgrade leader, current leader: %s", ft.raftNode.GetLeaderID())
	}

	session, err := ft.PrepareUpgradePackage(version, filePath)
	if err != nil {
		return err
	}

	session.DeviceID = deviceID

	ft.mu.Lock()
	ft.activeTransfers[deviceID] = session
	ft.mu.Unlock()

	dev, exists := ft.registry.GetDevice(deviceID)
	if !exists {
		return fmt.Errorf("device %s not found", deviceID)
	}

	dev.SetStatus("UPGRADING")

	upgradeStart := map[string]interface{}{
		"version":      version,
		"file_size":    session.FileSize,
		"total_chunks": session.TotalChunks,
		"checksum":     session.Checksum,
		"chunk_size":   ft.cfg.ChunkSize,
	}

	cmd := raft.UpgradeCommand{
		DeviceID:  deviceID,
		Version:   version,
		Status:    "IN_PROGRESS",
		Checksum:  session.Checksum,
		Timestamp: time.Now().Unix(),
	}
	cmdData, _ := json.Marshal(cmd)
	ft.raftNode.Propose("START_UPGRADE", cmdData)

	return ft.tcpServer.SendToDevice(deviceID, transport.MsgUpgradeStart, upgradeStart)
}

func (ft *FileTransfer) SendChunk(deviceID string, chunkIndex int) error {
	ft.mu.Lock()
	session, exists := ft.activeTransfers[deviceID]
	ft.mu.Unlock()

	if !exists {
		return fmt.Errorf("no active transfer for device %s", deviceID)
	}

	if chunkIndex >= session.TotalChunks {
		return fmt.Errorf("chunk index out of range: %d (total: %d)", chunkIndex, session.TotalChunks)
	}

	file, err := os.Open(session.FilePath)
	if err != nil {
		return fmt.Errorf("failed to open file: %v", err)
	}
	defer file.Close()

	offset := int64(chunkIndex) * int64(ft.cfg.ChunkSize)
	_, err = file.Seek(offset, io.SeekStart)
	if err != nil {
		return fmt.Errorf("failed to seek file: %v", err)
	}

	data := make([]byte, ft.cfg.ChunkSize)
	n, err := file.Read(data)
	if err != nil && err != io.EOF {
		return fmt.Errorf("failed to read chunk: %v", err)
	}
	data = data[:n]

	chunkChecksum := CalculateChecksum(data)

	chunkInfo := ChunkInfo{
		ChunkIndex:  chunkIndex,
		TotalChunks: session.TotalChunks,
		Data:        data,
		Checksum:    chunkChecksum,
		Size:        n,
	}

	if err := ft.tcpServer.SendToDevice(deviceID, transport.MsgChunkResponse, chunkInfo); err != nil {
		session.RetryCount++
		if session.RetryCount > ft.cfg.MaxRetries {
			session.Failed = true
			return fmt.Errorf("max retries exceeded for chunk %d", chunkIndex)
		}
		return err
	}

	ft.mu.Lock()
	session.ChunksSent++
	session.LastActivity = time.Now()
	ft.mu.Unlock()

	return nil
}

func (ft *FileTransfer) HandleChunkRequest(deviceID string, request ChunkRequest) error {
	if !ft.raftNode.IsUpgradeLeader() {
		return fmt.Errorf("only upgrade leader can serve chunks")
	}

	ft.mu.Lock()
	_, exists := ft.activeTransfers[deviceID]
	ft.mu.Unlock()

	if !exists {
		return fmt.Errorf("no active transfer for device %s", deviceID)
	}

	return ft.SendChunk(deviceID, request.ChunkIndex)
}

func (ft *FileTransfer) CompleteTransfer(deviceID string) error {
	ft.mu.Lock()
	session, exists := ft.activeTransfers[deviceID]
	ft.mu.Unlock()

	if !exists {
		return fmt.Errorf("no active transfer for device %s", deviceID)
	}

	session.Completed = true
	duration := time.Since(session.StartTime)
	fmt.Printf("Upgrade completed for device %s in %v\n", deviceID, duration)

	ft.mu.Lock()
	delete(ft.activeTransfers, deviceID)
	ft.mu.Unlock()

	return nil
}

func (ft *FileTransfer) FailTransfer(deviceID string, reason string) error {
	ft.mu.Lock()
	session, exists := ft.activeTransfers[deviceID]
	ft.mu.Unlock()

	if !exists {
		return fmt.Errorf("no active transfer for device %s", deviceID)
	}

	session.Failed = true
	fmt.Printf("Upgrade failed for device %s: %s\n", deviceID, reason)

	ft.mu.Lock()
	delete(ft.activeTransfers, deviceID)
	ft.mu.Unlock()

	return nil
}

func (ft *FileTransfer) BroadcastUpgrade(version, filePath string) error {
	if !ft.raftNode.IsUpgradeLeader() {
		return fmt.Errorf("not upgrade leader, current leader: %s", ft.raftNode.GetLeaderID())
	}

	devices := ft.registry.GetAllDevices()
	successCount := 0
	failCount := 0

	for _, dev := range devices {
		info := dev.GetInfo()
		if info.DeviceID == ft.raftNode.GetLeaderID() {
			continue
		}

		err := ft.StartUpgrade(info.DeviceID, version, filePath)
		if err != nil {
			fmt.Printf("Failed to start upgrade for %s: %v\n", info.DeviceID, err)
			failCount++
		} else {
			successCount++
		}
	}

	fmt.Printf("Upgrade broadcast: %d started, %d failed\n", successCount, failCount)
	return nil
}

func (ft *FileTransfer) GetTransferStatus(deviceID string) (*TransferSession, bool) {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	session, exists := ft.activeTransfers[deviceID]
	if !exists {
		return nil, false
	}
	sessionCopy := *session
	return &sessionCopy, true
}

func (ft *FileTransfer) GetAllTransfers() map[string]TransferSession {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	result := make(map[string]TransferSession)
	for k, v := range ft.activeTransfers {
		result[k] = *v
	}
	return result
}

func StoreUpgradePackage(srcPath, version string, upgradeDir string) (string, error) {
	if err := os.MkdirAll(upgradeDir, 0755); err != nil {
		return "", err
	}

	data, err := os.ReadFile(srcPath)
	if err != nil {
		return "", err
	}

	destPath := filepath.Join(upgradeDir, fmt.Sprintf("upgrade_%s.bin", version))
	if err := os.WriteFile(destPath, data, 0644); err != nil {
		return "", err
	}

	return destPath, nil
}
