package transport

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"raft-device-upgrade/device"
	"raft-device-upgrade/raft"
)

type MessageType int

const (
	MsgRegistration MessageType = iota
	MsgHeartbeat
	MsgUpgradeStart
	MsgUpgradeData
	MsgUpgradeComplete
	MsgUpgradeFailed
	MsgChunkRequest
	MsgChunkResponse
	MsgChecksumVerify
	MsgDiffUpgradeStart
	MsgDiffChunkResponse
	MsgDiffUpgradeComplete
	MsgDiffUpgradeFailed
)

type Message struct {
	Type    MessageType `json:"type"`
	Payload []byte      `json:"payload"`
}

type TCPServer struct {
	listener   net.Listener
	registry   *device.Registry
	raftNode   *raft.RaftNode
	conns      map[string]net.Conn
	mu         sync.Mutex
	stopCh     chan struct{}
	stopOnce   sync.Once
}

func NewTCPServer(registry *device.Registry, raftNode *raft.RaftNode) *TCPServer {
	return &TCPServer{
		registry: registry,
		raftNode: raftNode,
		conns:    make(map[string]net.Conn),
		stopCh:   make(chan struct{}),
	}
}

func (s *TCPServer) Listen(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", addr, err)
	}
	s.listener = listener
	fmt.Printf("TCP server listening on %s\n", addr)
	return nil
}

func (s *TCPServer) Accept() {
	for {
		select {
		case <-s.stopCh:
			return
		default:
		}

		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return
			default:
				fmt.Printf("Accept error: %v\n", err)
				continue
			}
		}

		go s.handleConnection(conn)
	}
}

func (s *TCPServer) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	deviceID := ""

	defer func() {
		if deviceID != "" {
			s.mu.Lock()
			delete(s.conns, deviceID)
			s.mu.Unlock()
			s.registry.Unregister(deviceID)
		}
	}()

	for {
		select {
		case <-s.stopCh:
			return
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if err != io.EOF {
				fmt.Printf("Read error from %s: %v\n", conn.RemoteAddr(), err)
			}
			return
		}

		var msg Message
		if err := json.Unmarshal(line, &msg); err != nil {
			fmt.Printf("Invalid message: %v\n", err)
			continue
		}

		switch msg.Type {
		case MsgRegistration:
			var regReq device.RegistrationRequest
			if err := json.Unmarshal(msg.Payload, &regReq); err != nil {
				fmt.Printf("Invalid registration request: %v\n", err)
				continue
			}

			dev, err := s.registry.Register(regReq, conn)
			if err != nil {
				SendMessage(conn, MsgRegistration,
					device.RegistrationResponse{Success: false, Message: err.Error()})
				continue
			}

			deviceID = regReq.DeviceID
			s.mu.Lock()
			s.conns[deviceID] = conn
			s.mu.Unlock()

			resp := device.RegistrationResponse{
				Success:  true,
				Message:  "Registration successful",
				LeaderID: s.raftNode.GetLeaderID(),
			}
			SendMessage(conn, MsgRegistration, resp)

			devInfo := dev.GetInfo()
			cmd := raft.UpgradeCommand{
				DeviceID:  deviceID,
				Version:   devInfo.Version,
				Timestamp: time.Now().Unix(),
			}
			cmdData, _ := json.Marshal(cmd)
			s.raftNode.Propose("REGISTER_DEVICE", cmdData)

		case MsgHeartbeat:
			if deviceID == "" {
				continue
			}
			if dev, exists := s.registry.GetDevice(deviceID); exists {
				dev.UpdateHeartbeat()
			}

		case MsgUpgradeComplete:
			if deviceID == "" {
				continue
			}
			if dev, exists := s.registry.GetDevice(deviceID); exists {
				dev.SetStatus("UPGRADED")
				var payload map[string]string
				json.Unmarshal(msg.Payload, &payload)
				if version, ok := payload["version"]; ok {
					dev.SetVersion(version)
				}

				cmd := raft.UpgradeCommand{
					DeviceID:  deviceID,
					Version:   payload["version"],
					Status:    "COMPLETED",
					Timestamp: time.Now().Unix(),
				}
				cmdData, _ := json.Marshal(cmd)
				s.raftNode.Propose("UPGRADE_COMPLETE", cmdData)
			}

		case MsgUpgradeFailed:
			if deviceID == "" {
				continue
			}
			if dev, exists := s.registry.GetDevice(deviceID); exists {
				dev.SetStatus("UPGRADE_FAILED")
			}

			cmd := raft.UpgradeCommand{
				DeviceID:  deviceID,
				Status:    "FAILED",
				Timestamp: time.Now().Unix(),
			}
			cmdData, _ := json.Marshal(cmd)
			s.raftNode.Propose("UPGRADE_FAILED", cmdData)
		}
	}
}

func (s *TCPServer) SendToDevice(deviceID string, msgType MessageType, payload interface{}) error {
	s.mu.Lock()
	conn, exists := s.conns[deviceID]
	s.mu.Unlock()

	if !exists {
		return fmt.Errorf("device %s not connected", deviceID)
	}

	return SendMessage(conn, msgType, payload)
}

func SendMessage(conn net.Conn, msgType MessageType, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	msg := Message{
		Type:    msgType,
		Payload: payloadBytes,
	}

	msgBytes, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	_, err = conn.Write(append(msgBytes, '\n'))
	return err
}

func (s *TCPServer) Broadcast(msgType MessageType, payload interface{}) {
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.conns))
	for _, conn := range s.conns {
		conns = append(conns, conn)
	}
	s.mu.Unlock()

	for _, conn := range conns {
		SendMessage(conn, msgType, payload)
	}
}

func (s *TCPServer) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.listener != nil {
			s.listener.Close()
		}
		s.mu.Lock()
		for _, conn := range s.conns {
			conn.Close()
		}
		s.mu.Unlock()
	})
}
