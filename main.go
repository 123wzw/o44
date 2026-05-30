package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"raft-device-upgrade/config"
	"raft-device-upgrade/device"
	"raft-device-upgrade/raft"
	"raft-device-upgrade/transport"
	"raft-device-upgrade/upgrade"
)

type Cluster struct {
	mu      sync.Mutex
	nodes   map[string]*Server
	cfg     *config.Config
	stopped map[string]bool
}

type Server struct {
	cfg              *config.Config
	registry         *device.Registry
	raftNode         *raft.RaftNode
	stateMachine     *raft.StateMachine
	tcpServer        *transport.TCPServer
	heartbeatMonitor *device.HeartbeatMonitor
	upgradeManager   *upgrade.UpgradeManager
}

func NewServer(cfg *config.Config, nodeID string) *Server {
	stateMachine := raft.NewStateMachine()
	raftNode := raft.NewRaftNode(nodeID, cfg.HeartbeatInterval, cfg.ElectionTimeout, stateMachine)
	registry := device.NewRegistry()
	tcpServer := transport.NewTCPServer(registry, raftNode)
	heartbeatMonitor := device.NewHeartbeatMonitor(registry, cfg.HeartbeatInterval, cfg.DeviceHeartbeatTimeout)
	upgradeManager := upgrade.NewUpgradeManager(cfg, registry, raftNode, tcpServer)

	return &Server{
		cfg:              cfg,
		registry:         registry,
		raftNode:         raftNode,
		stateMachine:     stateMachine,
		tcpServer:        tcpServer,
		heartbeatMonitor: heartbeatMonitor,
		upgradeManager:   upgradeManager,
	}
}

func (s *Server) Start() error {
	if err := s.tcpServer.Listen(s.cfg.ServerAddr); err != nil {
		return err
	}

	s.raftNode.Start()
	go s.tcpServer.Accept()
	go s.heartbeatMonitor.Start()
	s.upgradeManager.Start()

	fmt.Printf("Server started: NodeID=%s, Addr=%s\n", s.getNodeID(), s.cfg.ServerAddr)
	return nil
}

func (s *Server) Stop() {
	s.raftNode.Stop()
	s.tcpServer.Stop()
	s.heartbeatMonitor.Stop()
	s.upgradeManager.Stop()
}

func (s *Server) getNodeID() string {
	return s.raftNode.GetLeaderID()
}

func (s *Server) printStatus() {
	fmt.Printf("  State: %s | Role: %s | Leader: %s\n",
		s.getRaftStateString(), s.getRaftRoleString(), s.raftNode.GetLeaderID())
	fmt.Printf("  Devices: %d | Online: %d\n",
		s.registry.Count(), s.heartbeatMonitor.GetOnlineCount())
}

func (s *Server) getRaftStateString() string {
	switch s.raftNode.GetState() {
	case raft.Follower:
		return "Follower"
	case raft.Candidate:
		return "Candidate"
	case raft.Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

func (s *Server) getRaftRoleString() string {
	if s.raftNode.IsUpgradeLeader() {
		return "UpgradeLeader"
	}
	return "Normal"
}

func NewCluster(cfg *config.Config, nodeCount int) *Cluster {
	c := &Cluster{
		nodes:   make(map[string]*Server),
		cfg:     cfg,
		stopped: make(map[string]bool),
	}

	for i := 0; i < nodeCount; i++ {
		nodeID := fmt.Sprintf("node-%d", i+1)
		nodeCfg := *cfg
		nodeCfg.ServerAddr = fmt.Sprintf(":808%d", i+1)

		srv := NewServer(&nodeCfg, nodeID)
		c.nodes[nodeID] = srv
	}

	return c
}

func (c *Cluster) Start() error {
	for id, srv := range c.nodes {
		if err := srv.Start(); err != nil {
			return fmt.Errorf("failed to start %s: %v", id, err)
		}

		for peerID, peerSrv := range c.nodes {
			if peerID == id {
				continue
			}
			srv.raftNode.AddPeer(peerID, peerSrv.cfg.ServerAddr)
			srv.raftNode.SetPeerNode(peerID, peerSrv.raftNode)
		}
	}

	log.Println("[CLUSTER] All nodes started and peers connected")
	return nil
}

func (c *Cluster) Stop() {
	for _, srv := range c.nodes {
		srv.Stop()
	}
}

func (c *Cluster) PrintStatus() {
	c.mu.Lock()
	defer c.mu.Unlock()

	fmt.Println("\n=== Cluster Status ===")
	for id, srv := range c.nodes {
		stopped := c.stopped[id]
		if stopped {
			fmt.Printf("[%s] STOPPED\n", id)
			continue
		}
		fmt.Printf("[%s]", id)
		srv.printStatus()
	}
	fmt.Println()
}

func (c *Cluster) KillNode(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	srv, exists := c.nodes[nodeID]
	if !exists {
		fmt.Printf("Node %s not found\n", nodeID)
		return
	}

	if c.stopped[nodeID] {
		fmt.Printf("Node %s already stopped\n", nodeID)
		return
	}

	srv.Stop()
	c.stopped[nodeID] = true
	log.Printf("[CLUSTER] Node %s killed", nodeID)
}

func (c *Cluster) RestartNode(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	srv, exists := c.nodes[nodeID]
	if !exists {
		fmt.Printf("Node %s not found\n", nodeID)
		return
	}

	if !c.stopped[nodeID] {
		fmt.Printf("Node %s is already running\n", nodeID)
		return
	}

	sm := raft.NewStateMachine()
	newNode := raft.NewRaftNode(nodeID, c.cfg.HeartbeatInterval, c.cfg.ElectionTimeout, sm)
	srv.raftNode = newNode
	srv.stateMachine = sm

	for peerID, peerSrv := range c.nodes {
		if peerID == nodeID {
			continue
		}
		if c.stopped[peerID] {
			continue
		}
		newNode.AddPeer(peerID, peerSrv.cfg.ServerAddr)
		newNode.SetPeerNode(peerID, peerSrv.raftNode)

		peerSrv.raftNode.SetPeerNode(nodeID, newNode)
	}

	newNode.Start()
	c.stopped[nodeID] = false
	log.Printf("[CLUSTER] Node %s restarted", nodeID)
}

func (c *Cluster) TestLeaderFailover() {
	c.mu.Lock()
	var leaderID string
	for id, srv := range c.nodes {
		if !c.stopped[id] && srv.raftNode.IsUpgradeLeader() {
			leaderID = id
			break
		}
	}
	c.mu.Unlock()

	if leaderID == "" {
		fmt.Println("No leader found, waiting for election...")
		time.Sleep(c.cfg.ElectionTimeout * 2)

		c.mu.Lock()
		for id, srv := range c.nodes {
			if !c.stopped[id] && srv.raftNode.IsUpgradeLeader() {
				leaderID = id
				break
			}
		}
		c.mu.Unlock()
	}

	if leaderID == "" {
		fmt.Println("Still no leader. Cluster may not have enough nodes.")
		return
	}

	fmt.Printf("\n=== Leader Failover Test ===\n")
	fmt.Printf("Current leader: %s\n", leaderID)
	fmt.Printf("Killing leader at %s...\n", time.Now().Format("15:04:05.000"))

	c.KillNode(leaderID)

	fmt.Printf("Waiting for new leader election (timeout: %v)...\n", c.cfg.ElectionTimeout*3)

	deadline := time.Now().Add(c.cfg.ElectionTimeout * 3)
	newLeader := ""

	for time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)

		c.mu.Lock()
		for id, srv := range c.nodes {
			if !c.stopped[id] && srv.raftNode.GetState() == raft.Leader {
				newLeader = id
				break
			}
		}
		c.mu.Unlock()

		if newLeader != "" {
			break
		}
	}

	if newLeader != "" {
		elapsed := time.Since(deadline.Add(-c.cfg.ElectionTimeout * 3))
		fmt.Printf("NEW LEADER elected: %s (took %v)\n", newLeader, elapsed.Round(time.Millisecond))
	} else {
		fmt.Printf("FAIL: No leader elected within %v\n", c.cfg.ElectionTimeout*3)
	}

	fmt.Println()
}

func (c *Cluster) getLeaderServer() *Server {
	c.mu.Lock()
	defer c.mu.Unlock()

	for id, srv := range c.nodes {
		if !c.stopped[id] && srv.raftNode.IsUpgradeLeader() {
			return srv
		}
	}
	return nil
}

func (c *Cluster) SimulateDevice(deviceID, version string) {
	leader := c.getLeaderServer()
	if leader == nil {
		fmt.Println("No leader available to register device")
		return
	}

	dev := device.NewDevice(deviceID, version, "Simulated-Device", nil)
	leader.registry.Register(dev)
	dev.SetStatus("ONLINE")

	fmt.Printf("Device %s (v%s) simulated and registered\n", deviceID, version)
}

func (c *Cluster) StartIncrementalUpgrade(oldVersion, newVersion string, force bool) {
	leader := c.getLeaderServer()
	if leader == nil {
		fmt.Println("No leader available to start upgrade")
		return
	}

	oldPath := fmt.Sprintf("fw_%s.bin", oldVersion)
	newPath := fmt.Sprintf("fw_%s.bin", newVersion)

	if _, err := os.Stat(oldPath); os.IsNotExist(err) {
		fmt.Printf("Old firmware file not found: %s\n", oldPath)
		fmt.Println("Run 'create-test-fw' first to create test firmware files")
		return
	}
	if _, err := os.Stat(newPath); os.IsNotExist(err) {
		fmt.Printf("New firmware file not found: %s\n", newPath)
		fmt.Println("Run 'create-test-fw' first to create test firmware files")
		return
	}

	var err error
	if force {
		fmt.Printf("Starting FORCED incremental upgrade: %s -> %s\n", oldVersion, newVersion)
		err = leader.upgradeManager.StartIncrementalUpgradeAll(oldVersion, newVersion, oldPath, newPath)
	} else {
		fmt.Printf("Starting AUTO upgrade (diff size will be evaluated): %s -> %s\n", oldVersion, newVersion)
		_, err = leader.upgradeManager.StartIncrementalUpgradeAuto(oldVersion, newVersion, oldPath, newPath)
	}

	if err != nil {
		fmt.Printf("Failed to start upgrade: %v\n", err)
		return
	}

	fmt.Println("Upgrade initiated. Use 'upgrade-status' to check progress.")
}

func (c *Cluster) StartAutoUpgrade(oldVersion, newVersion string) {
	leader := c.getLeaderServer()
	if leader == nil {
		fmt.Println("No leader available to start upgrade")
		return
	}

	oldPath := fmt.Sprintf("fw_%s.bin", oldVersion)
	newPath := fmt.Sprintf("fw_%s.bin", newVersion)

	if _, err := os.Stat(oldPath); os.IsNotExist(err) {
		fmt.Printf("Old firmware file not found: %s\n", oldPath)
		fmt.Println("Run 'create-test-fw' first to create test firmware files")
		return
	}
	if _, err := os.Stat(newPath); os.IsNotExist(err) {
		fmt.Printf("New firmware file not found: %s\n", newPath)
		fmt.Println("Run 'create-test-fw' first to create test firmware files")
		return
	}

	_, err := leader.upgradeManager.StartIncrementalUpgradeAuto(oldVersion, newVersion, oldPath, newPath)
	if err != nil {
		fmt.Printf("Failed to start upgrade: %v\n", err)
		return
	}

	fmt.Println("Auto upgrade initiated. Use 'upgrade-status' to check progress.")
}

func (c *Cluster) PrintUpgradeStatus() {
	leader := c.getLeaderServer()
	if leader == nil {
		fmt.Println("No leader available")
		return
	}

	status := leader.upgradeManager.GetUpgradeStatus()
	if status == nil {
		fmt.Println("No upgrade in progress")
		return
	}

	modeStr := "FULL"
	if status.Mode == upgrade.ModeIncremental {
		modeStr = "INCREMENTAL"
	}

	fmt.Printf("\n=== Upgrade Status: %s ===\n", modeStr)
	fmt.Printf("Target Version: %s\n", status.Version)
	if status.OldVersion != "" {
		fmt.Printf("From Version: %s\n", status.OldVersion)
	}
	fmt.Printf("Total Chunks: %d\n", status.TotalChunks)
	fmt.Printf("Target Devices: %d\n", len(status.TargetDevices))

	if status.DiffInfo != nil {
		fmt.Printf("\nDiff Info:\n")
		fmt.Printf("  Old Size: %d bytes\n", status.DiffInfo.OldSize)
		fmt.Printf("  New Size: %d bytes\n", status.DiffInfo.NewSize)
		fmt.Printf("  Diff Size: %d bytes\n", status.DiffInfo.DiffSize)
		fmt.Printf("  Compression: %.2f%%\n", status.DiffInfo.CompressionRatio*100)
	}

	fmt.Printf("\nDevice Progress:\n")
	for _, devID := range status.TargetDevices {
		progress, _ := leader.upgradeManager.GetDeviceUpgradeProgress(devID)
		if progress == nil {
			continue
		}
		percent := 0
		if progress.TotalChunks > 0 {
			percent = (progress.ChunksDone * 100) / progress.TotalChunks
		}
		fmt.Printf("  %s: %s (%d/%d chunks, %d%%)\n",
			devID, progress.Status, progress.ChunksDone, progress.TotalChunks, percent)
		if progress.Error != "" {
			fmt.Printf("    Error: %s\n", progress.Error)
		}
	}
	fmt.Println()
}

func createTestFirmware(oldVersion, newVersion string) {
	oldPath := fmt.Sprintf("fw_%s.bin", oldVersion)
	newPath := fmt.Sprintf("fw_%s.bin", newVersion)

	size := 1024 * 1024
	oldData := make([]byte, size)
	for i := 0; i < size; i++ {
		oldData[i] = byte(i % 256)
	}

	copy(oldData[:64], []byte(fmt.Sprintf("FIRMWARE_V%s_", oldVersion)))

	if err := os.WriteFile(oldPath, oldData, 0644); err != nil {
		fmt.Printf("Failed to create old firmware: %v\n", err)
		return
	}

	newData := make([]byte, size+4096)
	copy(newData, oldData[:size/3])
	for i := size / 3; i < size/3+2048; i++ {
		newData[i] = byte((i + 128) % 256)
	}
	copy(newData[size/3+2048:size+2048], oldData[size/3:])
	for i := size + 2048; i < len(newData); i++ {
		newData[i] = byte(i % 128)
	}

	copy(newData[:64], []byte(fmt.Sprintf("FIRMWARE_V%s_", newVersion)))

	if err := os.WriteFile(newPath, newData, 0644); err != nil {
		fmt.Printf("Failed to create new firmware: %v\n", err)
		return
	}

	fmt.Printf("Created test firmware:\n")
	fmt.Printf("  %s: %d bytes\n", oldPath, len(oldData))
	fmt.Printf("  %s: %d bytes\n", newPath, len(newData))
	fmt.Println("Files created successfully. Use 'calc-diff' to check compression ratio.")
}

func calculateDiff(oldVersion, newVersion string) {
	oldPath := fmt.Sprintf("fw_%s.bin", oldVersion)
	newPath := fmt.Sprintf("fw_%s.bin", newVersion)

	oldData, err := os.ReadFile(oldPath)
	if err != nil {
		fmt.Printf("Failed to read old firmware: %v\n", err)
		return
	}

	newData, err := os.ReadFile(newPath)
	if err != nil {
		fmt.Printf("Failed to read new firmware: %v\n", err)
		return
	}

	start := time.Now()
	diffData, diffInfo, err := upgrade.GenerateDiff(oldData, newData, oldVersion, newVersion)
	elapsed := time.Since(start)

	if err != nil {
		fmt.Printf("Failed to generate diff: %v\n", err)
		return
	}

	diffPath := fmt.Sprintf("diff_%s_to_%s.patch", oldVersion, newVersion)
	if err := os.WriteFile(diffPath, diffData, 0644); err != nil {
		fmt.Printf("Failed to write diff file: %v\n", err)
		return
	}

	fmt.Printf("\n=== Diff Calculation Result ===\n")
	fmt.Printf("Old Firmware: %s (%d bytes)\n", oldPath, diffInfo.OldSize)
	fmt.Printf("New Firmware: %s (%d bytes)\n", newPath, diffInfo.NewSize)
	fmt.Printf("Diff File: %s (%d bytes)\n", diffPath, diffInfo.DiffSize)
	fmt.Printf("Compression Ratio: %.2f%%\n", diffInfo.CompressionRatio*100)
	fmt.Printf("Time Taken: %v\n", elapsed)
	fmt.Printf("Old Checksum: %s\n", diffInfo.OldChecksum)
	fmt.Printf("New Checksum: %s\n", diffInfo.NewChecksum)
	fmt.Printf("Diff Checksum: %s\n", diffInfo.DiffChecksum)

	if diffInfo.CompressionRatio < 0.8 {
		fmt.Printf("\n✓ RECOMMENDATION: Use INCREMENTAL upgrade (good compression ratio)\n")
	} else {
		fmt.Printf("\n⚠ RECOMMENDATION: Use FULL upgrade (poor compression ratio)\n")
	}

	fmt.Println("\nVerifying patch correctness...")
	reconstructed, err := upgrade.ApplyPatch(oldData, diffData)
	if err != nil {
		fmt.Printf("Patch verification failed: %v\n", err)
		return
	}

	if len(reconstructed) != len(newData) {
		fmt.Printf("Size mismatch: expected %d, got %d\n", len(newData), len(reconstructed))
		return
	}

	verifyOk := true
	for i := range newData {
		if reconstructed[i] != newData[i] {
			fmt.Printf("Data mismatch at byte %d: expected %d, got %d\n", i, newData[i], reconstructed[i])
			verifyOk = false
			break
		}
	}

	if verifyOk {
		fmt.Println("✓ Patch verification PASSED: reconstructed data matches original new firmware")
	} else {
		fmt.Println("✗ Patch verification FAILED")
	}
}

func runCLI(cluster *Cluster) {
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("> ")
		input, _ := reader.ReadString('\n')
		input = strings.TrimSpace(input)

		if input == "" {
			continue
		}

		parts := strings.SplitN(input, " ", 2)
		cmd := parts[0]

		switch cmd {
		case "help", "?":
			printHelp()

		case "status", "st":
			cluster.PrintStatus()

		case "kill":
			if len(parts) < 2 {
				fmt.Println("Usage: kill <node-id>")
				continue
			}
			cluster.KillNode(parts[1])

		case "restart":
			if len(parts) < 2 {
				fmt.Println("Usage: restart <node-id>")
				continue
			}
			cluster.RestartNode(parts[1])

		case "test-failover":
			cluster.TestLeaderFailover()

		case "simulate-device":
			if len(parts) < 2 {
				fmt.Println("Usage: simulate-device <device-id> [version]")
				continue
			}
			args := strings.Split(parts[1], " ")
			deviceID := args[0]
			version := "v1.0.0"
			if len(args) > 1 {
				version = args[1]
			}
			cluster.SimulateDevice(deviceID, version)

		case "create-test-fw":
			if len(parts) < 2 {
				fmt.Println("Usage: create-test-fw <old-ver> <new-ver>")
				continue
			}
			args := strings.Split(parts[1], " ")
			if len(args) < 2 {
				fmt.Println("Usage: create-test-fw <old-ver> <new-ver>")
				continue
			}
			createTestFirmware(args[0], args[1])

		case "calc-diff":
			if len(parts) < 2 {
				fmt.Println("Usage: calc-diff <old-ver> <new-ver>")
				continue
			}
			args := strings.Split(parts[1], " ")
			if len(args) < 2 {
				fmt.Println("Usage: calc-diff <old-ver> <new-ver>")
				continue
			}
			calculateDiff(args[0], args[1])

		case "start-incremental-upgrade":
			if len(parts) < 2 {
				fmt.Println("Usage: start-incremental-upgrade <old-ver> <new-ver> [force]")
				continue
			}
			args := strings.Split(parts[1], " ")
			if len(args) < 2 {
				fmt.Println("Usage: start-incremental-upgrade <old-ver> <new-ver> [force]")
				continue
			}
			force := len(args) > 2 && args[2] == "force"
			cluster.StartIncrementalUpgrade(args[0], args[1], force)

		case "start-auto-upgrade":
			if len(parts) < 2 {
				fmt.Println("Usage: start-auto-upgrade <old-ver> <new-ver>")
				continue
			}
			args := strings.Split(parts[1], " ")
			if len(args) < 2 {
				fmt.Println("Usage: start-auto-upgrade <old-ver> <new-ver>")
				continue
			}
			cluster.StartAutoUpgrade(args[0], args[1])

		case "upgrade-status":
			cluster.PrintUpgradeStatus()

		case "quit", "exit":
			return

		default:
			fmt.Printf("Unknown command: %s. Type 'help' for commands.\n", cmd)
		}
	}
}

func printHelp() {
	fmt.Println("\n=== Raft Cluster Simulator ===")
	fmt.Println("  status, st        - Show all node statuses")
	fmt.Println("  kill <node-id>    - Kill a node (simulates crash)")
	fmt.Println("  restart <node-id> - Restart a killed node")
	fmt.Println("  test-failover     - Kill current leader, measure re-election time")
	fmt.Println("  simulate-device <device-id> [version] - Simulate a device connection")
	fmt.Println("  create-test-fw <old-ver> <new-ver>    - Create test firmware pair for diff")
	fmt.Println("  calc-diff <old-ver> <new-ver>         - Calculate diff between firmware versions")
	fmt.Println("  start-incremental-upgrade <old-ver> <new-ver> [force]")
	fmt.Println("  start-auto-upgrade <old-ver> <new-ver>")
	fmt.Println("  upgrade-status                       - Show current upgrade status")
	fmt.Println("  quit, exit        - Exit")
	fmt.Println()
}

func main() {
	cfg := config.DefaultConfig()
	nodeCount := 3

	if len(os.Args) > 1 {
		if n, err := strconv.Atoi(os.Args[1]); err == nil && n >= 1 {
			nodeCount = n
		}
	}

	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.Lshortfile)

	fmt.Printf("Starting Raft cluster with %d nodes...\n", nodeCount)
	fmt.Printf("Config: HeartbeatInterval=%v, ElectionTimeout=%v\n",
		cfg.HeartbeatInterval, cfg.ElectionTimeout)

	cluster := NewCluster(cfg, nodeCount)
	if err := cluster.Start(); err != nil {
		fmt.Printf("Failed to start cluster: %v\n", err)
		os.Exit(1)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		cluster.Stop()
		os.Exit(0)
	}()

	fmt.Println("\nType 'help' for available commands")
	runCLI(cluster)
	cluster.Stop()
}
