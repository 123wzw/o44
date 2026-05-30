package upgrade

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

type UpgradeMode int

const (
	ModeFull UpgradeMode = iota
	ModeIncremental
)

type DiffChunkInfo struct {
	DeviceID     string `json:"device_id"`
	ChunkIndex   int    `json:"chunk_index"`
	TotalChunks  int    `json:"total_chunks"`
	Data         []byte `json:"data"`
	Checksum     string `json:"checksum"`
	Size         int    `json:"size"`
	IsDiff       bool   `json:"is_diff"`
	OldVersion   string `json:"old_version,omitempty"`
	NewVersion   string `json:"new_version,omitempty"`
	OldChecksum  string `json:"old_checksum,omitempty"`
	NewChecksum  string `json:"new_checksum,omitempty"`
	OldFileSize  int64  `json:"old_file_size,omitempty"`
	NewFileSize  int64  `json:"new_file_size,omitempty"`
	DiffInfo     *DiffInfo `json:"diff_info,omitempty"`
}

type DeltaUpgradeSession struct {
	mu           sync.Mutex
	DeviceID     string
	OldVersion   string
	NewVersion   string
	OldFilePath  string
	NewFilePath  string
	DiffFilePath string
	OldFileSize  int64
	NewFileSize  int64
	DiffSize     int64
	OldChecksum  string
	NewChecksum  string
	DiffChecksum string
	TotalChunks  int
	ChunksSent   int
	ChunksAcked  int
	StartTime    time.Time
	LastActivity time.Time
	Completed    bool
	Failed       bool
	RetryCount   int
	DiffInfo     *DiffInfo
}

type DiffChunkRequest struct {
	DeviceID   string `json:"device_id"`
	ChunkIndex int    `json:"chunk_index"`
	IsDiff     bool   `json:"is_diff"`
}

type IncrementalUpgradeManager struct {
	mu             sync.Mutex
	activeSessions map[string]*DeltaUpgradeSession
	completedDiffs map[string]*DiffInfo
}

func NewIncrementalUpgradeManager() *IncrementalUpgradeManager {
	return &IncrementalUpgradeManager{
		activeSessions: make(map[string]*DeltaUpgradeSession),
		completedDiffs: make(map[string]*DiffInfo),
	}
}

func (ium *IncrementalUpgradeManager) PrepareIncrementalUpgrade(
	deviceID, oldVersion, newVersion, oldFilePath, newFilePath string) (*DeltaUpgradeSession, error) {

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

	diffPath := fmt.Sprintf("%s_to_%s.patch", oldVersion, newVersion)
	if err := os.WriteFile(diffPath, diffData, 0644); err != nil {
		return nil, fmt.Errorf("write diff file failed: %v", err)
	}

	totalChunks := (len(diffData) + 65535) / 65536

	session := &DeltaUpgradeSession{
		DeviceID:     deviceID,
		OldVersion:   oldVersion,
		NewVersion:   newVersion,
		OldFilePath:  oldFilePath,
		NewFilePath:  newFilePath,
		DiffFilePath: diffPath,
		OldFileSize:  diffInfo.OldSize,
		NewFileSize:  diffInfo.NewSize,
		DiffSize:     diffInfo.DiffSize,
		OldChecksum:  diffInfo.OldChecksum,
		NewChecksum:  diffInfo.NewChecksum,
		DiffChecksum: diffInfo.DiffChecksum,
		TotalChunks:  totalChunks,
		StartTime:    time.Now(),
		LastActivity: time.Now(),
		DiffInfo:     diffInfo,
	}

	ium.mu.Lock()
	ium.activeSessions[deviceID] = session
	ium.completedDiffs[oldVersion+"_"+newVersion] = diffInfo
	ium.mu.Unlock()

	return session, nil
}

func (ium *IncrementalUpgradeManager) GetDiffChunk(deviceID string, chunkIndex int, chunkSize int) (*DiffChunkInfo, error) {
	ium.mu.Lock()
	session, exists := ium.activeSessions[deviceID]
	ium.mu.Unlock()

	if !exists {
		return nil, fmt.Errorf("no active incremental upgrade session for device %s", deviceID)
	}

	if chunkIndex >= session.TotalChunks {
		return nil, fmt.Errorf("chunk index out of range")
	}

	diffData, err := os.ReadFile(session.DiffFilePath)
	if err != nil {
		return nil, fmt.Errorf("read diff file failed: %v", err)
	}

	offset := chunkIndex * chunkSize
	end := offset + chunkSize
	if end > len(diffData) {
		end = len(diffData)
	}
	data := diffData[offset:end]

	chunk := &DiffChunkInfo{
		DeviceID:    deviceID,
		ChunkIndex:  chunkIndex,
		TotalChunks: session.TotalChunks,
		Data:        data,
		Checksum:    CalculateChecksum(data),
		Size:        len(data),
		IsDiff:      true,
		OldVersion:  session.OldVersion,
		NewVersion:  session.NewVersion,
		OldChecksum: session.OldChecksum,
		NewChecksum: session.NewChecksum,
		OldFileSize: session.OldFileSize,
		NewFileSize: session.NewFileSize,
		DiffInfo:    session.DiffInfo,
	}

	ium.mu.Lock()
	session.ChunksSent++
	session.LastActivity = time.Now()
	ium.mu.Unlock()

	return chunk, nil
}

func (ium *IncrementalUpgradeManager) GetSession(deviceID string) (*DeltaUpgradeSession, bool) {
	ium.mu.Lock()
	defer ium.mu.Unlock()
	session, exists := ium.activeSessions[deviceID]
	if !exists {
		return nil, false
	}
	sessionCopy := *session
	return &sessionCopy, true
}

func (ium *IncrementalUpgradeManager) CompleteSession(deviceID string) error {
	ium.mu.Lock()
	defer ium.mu.Unlock()

	session, exists := ium.activeSessions[deviceID]
	if !exists {
		return fmt.Errorf("no active session for device %s", deviceID)
	}

	session.Completed = true
	duration := time.Since(session.StartTime)
	fmt.Printf("Incremental upgrade completed for device %s in %v\n", deviceID, duration)
	fmt.Printf("  Original size: %d bytes\n", session.NewFileSize)
	fmt.Printf("  Diff size: %d bytes\n", session.DiffSize)
	fmt.Printf("  Compression ratio: %.2f%%\n", session.DiffInfo.CompressionRatio*100)

	delete(ium.activeSessions, deviceID)
	return nil
}

func (ium *IncrementalUpgradeManager) FailSession(deviceID string, reason string) error {
	ium.mu.Lock()
	defer ium.mu.Unlock()

	session, exists := ium.activeSessions[deviceID]
	if !exists {
		return fmt.Errorf("no active session for device %s", deviceID)
	}

	session.Failed = true
	fmt.Printf("Incremental upgrade failed for device %s: %s\n", deviceID, reason)

	delete(ium.activeSessions, deviceID)
	return nil
}

func (ium *IncrementalUpgradeManager) AcknowledgeChunk(deviceID string, chunkIndex int) {
	ium.mu.Lock()
	defer ium.mu.Unlock()

	if session, exists := ium.activeSessions[deviceID]; exists {
		session.ChunksAcked++
		session.LastActivity = time.Now()
	}
}

type DiffReconstructor struct {
	mu             sync.Mutex
	oldData        []byte
	patchData      []byte
	diffChunks     map[int][]byte
	expectedChunks int
	oldVersion     string
	newVersion     string
	expectedChecksum string
	targetChecksum string
}

func NewDiffReconstructor(oldData []byte, expectedChunks int, oldVersion, newVersion, expectedChecksum, targetChecksum string) *DiffReconstructor {
	return &DiffReconstructor{
		oldData:        oldData,
		diffChunks:     make(map[int][]byte),
		expectedChunks: expectedChunks,
		oldVersion:     oldVersion,
		newVersion:     newVersion,
		expectedChecksum: expectedChecksum,
		targetChecksum: targetChecksum,
	}
}

func (dr *DiffReconstructor) AddChunk(chunk *DiffChunkInfo) error {
	dr.mu.Lock()
	defer dr.mu.Unlock()

	if chunk.ChunkIndex >= dr.expectedChunks {
		return fmt.Errorf("chunk index out of range: %d >= %d", chunk.ChunkIndex, dr.expectedChunks)
	}

	actualChecksum := CalculateChecksum(chunk.Data)
	if actualChecksum != chunk.Checksum {
		return fmt.Errorf("chunk %d checksum mismatch", chunk.ChunkIndex)
	}

	dr.diffChunks[chunk.ChunkIndex] = chunk.Data
	return nil
}

func (dr *DiffReconstructor) IsComplete() bool {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	return len(dr.diffChunks) == dr.expectedChunks
}

func (dr *DiffReconstructor) GetMissingChunks() []int {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	missing := make([]int, 0)
	for i := 0; i < dr.expectedChunks; i++ {
		if _, exists := dr.diffChunks[i]; !exists {
			missing = append(missing, i)
		}
	}
	return missing
}

func (dr *DiffReconstructor) Reconstruct() ([]byte, error) {
	dr.mu.Lock()
	defer dr.mu.Unlock()

	if len(dr.diffChunks) != dr.expectedChunks {
		return nil, fmt.Errorf("not all chunks received, missing %d", dr.expectedChunks-len(dr.diffChunks))
	}

	var fullPatch []byte
	for i := 0; i < dr.expectedChunks; i++ {
		data, exists := dr.diffChunks[i]
		if !exists {
			return nil, fmt.Errorf("missing chunk %d", i)
		}
		fullPatch = append(fullPatch, data...)
	}

	patchChecksum := CalculateChecksum(fullPatch)
	if patchChecksum != dr.expectedChecksum {
		return nil, fmt.Errorf("patch checksum mismatch: expected %s, got %s", dr.expectedChecksum, patchChecksum)
	}

	newData, err := ApplyPatch(dr.oldData, fullPatch)
	if err != nil {
		return nil, fmt.Errorf("apply patch failed: %v", err)
	}

	newChecksum := CalculateChecksum(newData)
	if newChecksum != dr.targetChecksum {
		return nil, fmt.Errorf("reconstructed file checksum mismatch: expected %s, got %s", dr.targetChecksum, newChecksum)
	}

	return newData, nil
}

func ShouldUseIncremental(oldSize, newSize, diffSize int64) bool {
	if oldSize == 0 || newSize == 0 {
		return false
	}

	ratio := float64(diffSize) / float64(newSize)
	return ratio < 0.8
}

func (ium *IncrementalUpgradeManager) GetDiffInfo(oldVersion, newVersion string) (*DiffInfo, bool) {
	ium.mu.Lock()
	defer ium.mu.Unlock()
	key := oldVersion + "_" + newVersion
	info, exists := ium.completedDiffs[key]
	if !exists {
		return nil, false
	}
	infoCopy := *info
	return &infoCopy, true
}

func (chunk *DiffChunkInfo) ToJSON() ([]byte, error) {
	return json.Marshal(chunk)
}

func ParseDiffChunkInfo(data []byte) (*DiffChunkInfo, error) {
	var chunk DiffChunkInfo
	if err := json.Unmarshal(data, &chunk); err != nil {
		return nil, err
	}
	return &chunk, nil
}
