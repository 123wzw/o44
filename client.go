package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"raft-device-upgrade/device"
	"raft-device-upgrade/transport"
	"raft-device-upgrade/upgrade"
)

type DeviceClient struct {
	deviceID   string
	version    string
	model      string
	conn       net.Conn
	serverAddr string
	stopCh     chan struct{}

	chunksMu       sync.Mutex
	clientChunks   [][]byte
	clientVerified map[int]bool
	totalChunks    int

	diffReconstructor *upgrade.DiffReconstructor
	oldFirmwarePath   string
	oldFirmwareData   []byte
	isIncremental     bool
}

func NewDeviceClient(deviceID, version, model, serverAddr string) *DeviceClient {
	return &DeviceClient{
		deviceID:       deviceID,
		version:        version,
		model:          model,
		serverAddr:     serverAddr,
		stopCh:         make(chan struct{}),
		clientVerified: make(map[int]bool),
	}
}

func (c *DeviceClient) Connect() error {
	conn, err := net.Dial("tcp", c.serverAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to server: %v", err)
	}
	c.conn = conn
	return nil
}

func (c *DeviceClient) Register() error {
	req := device.RegistrationRequest{
		DeviceID:      c.deviceID,
		Version:       c.version,
		HardwareModel: c.model,
	}

	msg := transport.Message{
		Type:    transport.MsgRegistration,
		Payload: mustMarshal(req),
	}

	_, err := c.conn.Write(append(mustMarshal(msg), '\n'))
	if err != nil {
		return err
	}

	buf := make([]byte, 4096)
	n, err := c.conn.Read(buf)
	if err != nil {
		return err
	}

	var resp transport.Message
	if err := json.Unmarshal(buf[:n], &resp); err != nil {
		return err
	}

	var regResp device.RegistrationResponse
	if err := json.Unmarshal(resp.Payload, &regResp); err != nil {
		return err
	}

	if !regResp.Success {
		return fmt.Errorf("registration failed: %s", regResp.Message)
	}

	fmt.Printf("Device %s registered successfully\n", c.deviceID)
	if regResp.LeaderID != "" {
		fmt.Printf("Current Upgrade Leader: %s\n", regResp.LeaderID)
	}

	return nil
}

func (c *DeviceClient) StartHeartbeat(interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		for {
			select {
			case <-ticker.C:
				msg := transport.Message{
					Type:    transport.MsgHeartbeat,
					Payload: []byte(`{"status":"alive"}`),
				}
				c.conn.Write(append(mustMarshal(msg), '\n'))
			case <-c.stopCh:
				ticker.Stop()
				return
			}
		}
	}()
}

func (c *DeviceClient) ListenForUpgrade() {
	reader := bufio.NewReader(c.conn)
	go func() {
		for {
			select {
			case <-c.stopCh:
				return
			default:
			}

			line, err := reader.ReadBytes('\n')
			if err != nil {
				fmt.Printf("Device %s disconnected: %v\n", c.deviceID, err)
				return
			}

			var msg transport.Message
			if err := json.Unmarshal(line, &msg); err != nil {
				continue
			}

			c.handleMessage(msg)
		}
	}()
}

func (c *DeviceClient) handleMessage(msg transport.Message) {
	switch msg.Type {
	case transport.MsgUpgradeStart:
		var upgradeInfo map[string]interface{}
		json.Unmarshal(msg.Payload, &upgradeInfo)
		fmt.Printf("\n=== Device %s received upgrade request ===\n", c.deviceID)
		fmt.Printf("Version: %v\n", upgradeInfo["version"])
		fmt.Printf("File Size: %v bytes\n", upgradeInfo["file_size"])
		fmt.Printf("Total Chunks: %v\n", upgradeInfo["total_chunks"])
		fmt.Printf("Checksum: %v\n", upgradeInfo["checksum"])
		fmt.Printf("Chunk Size: %v bytes\n", upgradeInfo["chunk_size"])

		c.isIncremental = false
		go c.downloadUpgrade(upgradeInfo)

	case transport.MsgDiffUpgradeStart:
		var upgradeInfo map[string]interface{}
		json.Unmarshal(msg.Payload, &upgradeInfo)
		fmt.Printf("\n=== Device %s received INCREMENTAL upgrade request ===\n", c.deviceID)
		fmt.Printf("Old Version: %v -> New Version: %v\n", upgradeInfo["old_version"], upgradeInfo["new_version"])
		fmt.Printf("Diff Size: %v bytes\n", upgradeInfo["diff_size"])
		fmt.Printf("Total Chunks: %v\n", upgradeInfo["total_chunks"])
		fmt.Printf("Diff Checksum: %v\n", upgradeInfo["diff_checksum"])
		fmt.Printf("Target Checksum: %v\n", upgradeInfo["target_checksum"])

		c.isIncremental = true
		go c.downloadIncrementalUpgrade(upgradeInfo)

	case transport.MsgChunkResponse:
		var chunk upgrade.ChunkInfo
		json.Unmarshal(msg.Payload, &chunk)
		c.handleChunk(chunk)

	case transport.MsgDiffChunkResponse:
		chunk, err := upgrade.ParseDiffChunkInfo(msg.Payload)
		if err != nil {
			fmt.Printf("Device %s failed to parse diff chunk: %v\n", c.deviceID, err)
			return
		}
		c.handleDiffChunk(chunk)
	}
}

func (c *DeviceClient) downloadUpgrade(upgradeInfo map[string]interface{}) {
	version := fmt.Sprintf("%v", upgradeInfo["version"])
	c.totalChunks = int(upgradeInfo["total_chunks"].(float64))
	expectedChecksum := fmt.Sprintf("%v", upgradeInfo["checksum"])

	c.chunksMu.Lock()
	c.clientChunks = make([][]byte, c.totalChunks)
	c.clientVerified = make(map[int]bool)
	c.chunksMu.Unlock()

	fmt.Printf("Device %s starting download...\n", c.deviceID)

	for i := 0; i < c.totalChunks; i++ {
		req := transport.Message{
			Type: transport.MsgChunkRequest,
			Payload: mustMarshal(upgrade.ChunkRequest{
				DeviceID:   c.deviceID,
				ChunkIndex: i,
			}),
		}
		c.conn.Write(append(mustMarshal(req), '\n'))
		time.Sleep(50 * time.Millisecond)
	}

	timeout := time.After(30 * time.Second)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			fmt.Printf("Device %s upgrade timeout\n", c.deviceID)
			c.sendUpgradeFailed("timeout")
			return
		case <-ticker.C:
			c.chunksMu.Lock()
			verifiedCount := len(c.clientVerified)
			c.chunksMu.Unlock()

			if verifiedCount == c.totalChunks {
				fmt.Printf("Device %s downloaded all chunks, verifying...\n", c.deviceID)
				if c.verifyAndComplete(expectedChecksum, version) {
					return
				}
			}

			c.chunksMu.Lock()
			missing := make([]int, 0)
			for i := 0; i < c.totalChunks; i++ {
				if !c.clientVerified[i] {
					missing = append(missing, i)
				}
			}
			c.chunksMu.Unlock()

			if len(missing) > 0 && len(missing) < 5 {
				fmt.Printf("Device %s requesting missing chunks: %v\n", c.deviceID, missing)
				for _, idx := range missing {
					req := transport.Message{
						Type: transport.MsgChunkRequest,
						Payload: mustMarshal(upgrade.ChunkRequest{
							DeviceID:   c.deviceID,
							ChunkIndex: idx,
						}),
					}
					c.conn.Write(append(mustMarshal(req), '\n'))
				}
			}
		}
	}
}

func (c *DeviceClient) handleChunk(chunk upgrade.ChunkInfo) {
	result := upgrade.VerifyChunk(chunk)
	if !result.Success {
		fmt.Printf("Device %s chunk %d checksum mismatch\n", c.deviceID, chunk.ChunkIndex)
		return
	}

	c.chunksMu.Lock()
	if chunk.ChunkIndex < len(c.clientChunks) {
		c.clientChunks[chunk.ChunkIndex] = chunk.Data
		c.clientVerified[chunk.ChunkIndex] = true
	}
	c.chunksMu.Unlock()

	fmt.Printf("Device %s received chunk %d/%d\n", c.deviceID, chunk.ChunkIndex+1, chunk.TotalChunks)
}

func (c *DeviceClient) verifyAndComplete(expectedChecksum, version string) bool {
	c.chunksMu.Lock()
	var fullData []byte
	for _, chunk := range c.clientChunks {
		fullData = append(fullData, chunk...)
	}
	c.chunksMu.Unlock()

	actualChecksum := upgrade.CalculateChecksum(fullData)
	if actualChecksum != expectedChecksum {
		fmt.Printf("Device %s final checksum mismatch\n", c.deviceID)
		fmt.Printf("Expected: %s\n", expectedChecksum)
		fmt.Printf("Actual: %s\n", actualChecksum)
		c.sendUpgradeFailed("checksum mismatch")
		return false
	}

	fmt.Printf("Device %s upgrade verified successfully!\n", c.deviceID)
	fmt.Printf("New version: %s\n", version)
	c.version = version
	c.sendUpgradeComplete(version)
	return true
}

func (c *DeviceClient) sendUpgradeComplete(version string) {
	msg := transport.Message{
		Type: transport.MsgUpgradeComplete,
		Payload: mustMarshal(map[string]string{
			"device_id": c.deviceID,
			"version":   version,
			"status":    "success",
		}),
	}
	c.conn.Write(append(mustMarshal(msg), '\n'))
}

func (c *DeviceClient) sendUpgradeFailed(reason string) {
	msg := transport.Message{
		Type: transport.MsgUpgradeFailed,
		Payload: mustMarshal(map[string]string{
			"device_id": c.deviceID,
			"reason":    reason,
		}),
	}
	c.conn.Write(append(mustMarshal(msg), '\n'))
}

func (c *DeviceClient) downloadIncrementalUpgrade(upgradeInfo map[string]interface{}) {
	oldVersion := fmt.Sprintf("%v", upgradeInfo["old_version"])
	newVersion := fmt.Sprintf("%v", upgradeInfo["new_version"])
	c.totalChunks = int(upgradeInfo["total_chunks"].(float64))
	diffChecksum := fmt.Sprintf("%v", upgradeInfo["diff_checksum"])
	targetChecksum := fmt.Sprintf("%v", upgradeInfo["target_checksum"])

	oldFirmwarePath := fmt.Sprintf("firmware_%s.bin", c.version)
	oldData, err := os.ReadFile(oldFirmwarePath)
	if err != nil {
		oldData = []byte(fmt.Sprintf("old_firmware_%s_data", oldVersion))
		fmt.Printf("Device %s: Using simulated old firmware data\n", c.deviceID)
	} else {
		fmt.Printf("Device %s: Using existing firmware file: %s\n", c.deviceID, oldFirmwarePath)
	}

	c.oldFirmwareData = oldData
	c.diffReconstructor = upgrade.NewDiffReconstructor(
		oldData, c.totalChunks, oldVersion, newVersion, diffChecksum, targetChecksum)

	fmt.Printf("Device %s starting incremental download...\n", c.deviceID)

	for i := 0; i < c.totalChunks; i++ {
		req := transport.Message{
			Type: transport.MsgChunkRequest,
			Payload: mustMarshal(upgrade.DiffChunkRequest{
				DeviceID:   c.deviceID,
				ChunkIndex: i,
				IsDiff:     true,
			}),
		}
		c.conn.Write(append(mustMarshal(req), '\n'))
		time.Sleep(50 * time.Millisecond)
	}

	timeout := time.After(30 * time.Second)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			fmt.Printf("Device %s incremental upgrade timeout\n", c.deviceID)
			c.sendIncrementalUpgradeFailed("timeout")
			return
		case <-ticker.C:
			if c.diffReconstructor.IsComplete() {
				fmt.Printf("Device %s downloaded all diff chunks, reconstructing...\n", c.deviceID)
				if c.verifyAndCompleteIncremental(newVersion) {
					return
				}
			}

			missing := c.diffReconstructor.GetMissingChunks()
			if len(missing) > 0 && len(missing) < 5 {
				fmt.Printf("Device %s requesting missing diff chunks: %v\n", c.deviceID, missing)
				for _, idx := range missing {
					req := transport.Message{
						Type: transport.MsgChunkRequest,
						Payload: mustMarshal(upgrade.DiffChunkRequest{
							DeviceID:   c.deviceID,
							ChunkIndex: idx,
							IsDiff:     true,
						}),
					}
					c.conn.Write(append(mustMarshal(req), '\n'))
				}
			}
		}
	}
}

func (c *DeviceClient) handleDiffChunk(chunk *upgrade.DiffChunkInfo) {
	if c.diffReconstructor == nil {
		fmt.Printf("Device %s: No active incremental upgrade session\n", c.deviceID)
		return
	}

	err := c.diffReconstructor.AddChunk(chunk)
	if err != nil {
		fmt.Printf("Device %s diff chunk %d error: %v\n", c.deviceID, chunk.ChunkIndex, err)
		return
	}

	fmt.Printf("Device %s received diff chunk %d/%d\n", c.deviceID, chunk.ChunkIndex+1, chunk.TotalChunks)
}

func (c *DeviceClient) verifyAndCompleteIncremental(newVersion string) bool {
	newData, err := c.diffReconstructor.Reconstruct()
	if err != nil {
		fmt.Printf("Device %s patch reconstruction failed: %v\n", c.deviceID, err)
		c.sendIncrementalUpgradeFailed(err.Error())
		return false
	}

	newFirmwarePath := fmt.Sprintf("firmware_%s.bin", newVersion)
	if err := os.WriteFile(newFirmwarePath, newData, 0644); err != nil {
		fmt.Printf("Device %s warning: failed to save new firmware to file: %v\n", c.deviceID, err)
	} else {
		fmt.Printf("Device %s: New firmware saved to %s\n", c.deviceID, newFirmwarePath)
	}

	fmt.Printf("Device %s incremental upgrade verified successfully!\n", c.deviceID)
	fmt.Printf("Old version: %s -> New version: %s\n", c.version, newVersion)
	c.version = newVersion
	c.sendIncrementalUpgradeComplete(newVersion)
	return true
}

func (c *DeviceClient) sendIncrementalUpgradeComplete(version string) {
	msg := transport.Message{
		Type: transport.MsgDiffUpgradeComplete,
		Payload: mustMarshal(map[string]string{
			"device_id": c.deviceID,
			"version":   version,
			"status":    "success",
		}),
	}
	c.conn.Write(append(mustMarshal(msg), '\n'))
}

func (c *DeviceClient) sendIncrementalUpgradeFailed(reason string) {
	msg := transport.Message{
		Type: transport.MsgDiffUpgradeFailed,
		Payload: mustMarshal(map[string]string{
			"device_id": c.deviceID,
			"reason":    reason,
		}),
	}
	c.conn.Write(append(mustMarshal(msg), '\n'))
}

func (c *DeviceClient) Close() {
	close(c.stopCh)
	if c.conn != nil {
		c.conn.Close()
	}
}

func mustMarshal(v interface{}) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: device-client <device_id> <server_addr> [version] [model]")
		fmt.Println("Example: device-client device-001 :8080 v1.0.0 ESP32-S3")
		os.Exit(1)
	}

	deviceID := os.Args[1]
	serverAddr := os.Args[2]
	version := "v1.0.0"
	model := "ESP32-S3"

	if len(os.Args) > 3 {
		version = os.Args[3]
	}
	if len(os.Args) > 4 {
		model = os.Args[4]
	}

	client := NewDeviceClient(deviceID, version, model, serverAddr)
	defer client.Close()

	if err := client.Connect(); err != nil {
		fmt.Printf("Failed to connect: %v\n", err)
		os.Exit(1)
	}

	if err := client.Register(); err != nil {
		fmt.Printf("Failed to register: %v\n", err)
		os.Exit(1)
	}

	client.StartHeartbeat(500 * time.Millisecond)
	client.ListenForUpgrade()

	fmt.Printf("Device %s running. Press Enter to exit...\n", deviceID)
	bufio.NewReader(os.Stdin).ReadBytes('\n')
}
