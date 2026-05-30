package device

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"
)

type RegistrationRequest struct {
	DeviceID      string `json:"device_id"`
	Version       string `json:"version"`
	HardwareModel string `json:"hardware_model"`
}

type RegistrationResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
	LeaderID string `json:"leader_id,omitempty"`
}

type Registry struct {
	mu      sync.RWMutex
	devices map[string]*Device
}

func NewRegistry() *Registry {
	return &Registry{
		devices: make(map[string]*Device),
	}
}

func (r *Registry) Register(req RegistrationRequest, conn net.Conn) (*Device, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, exists := r.devices[req.DeviceID]; exists {
		existing.Close()
	}

	device := NewDevice(req.DeviceID, req.Version, req.HardwareModel, conn)
	r.devices[req.DeviceID] = device

	fmt.Printf("Device registered: %s (Version: %s, Model: %s)\n",
		req.DeviceID, req.Version, req.HardwareModel)

	return device, nil
}

func (r *Registry) Unregister(deviceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if device, exists := r.devices[deviceID]; exists {
		device.Close()
		delete(r.devices, deviceID)
		fmt.Printf("Device unregistered: %s\n", deviceID)
	}
}

func (r *Registry) GetDevice(deviceID string) (*Device, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	device, exists := r.devices[deviceID]
	return device, exists
}

func (r *Registry) GetAllDevices() []*Device {
	r.mu.RLock()
	defer r.mu.RUnlock()

	devices := make([]*Device, 0, len(r.devices))
	for _, d := range r.devices {
		devices = append(devices, d)
	}
	return devices
}

func (r *Registry) GetOnlineDevices(timeout time.Duration) []*Device {
	r.mu.RLock()
	defer r.mu.RUnlock()

	devices := make([]*Device, 0)
	for _, d := range r.devices {
		if d.IsOnline(timeout) {
			devices = append(devices, d)
		}
	}
	return devices
}

func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.devices)
}

func (r *Registry) GetDeviceInfos() []DeviceInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	infos := make([]DeviceInfo, 0, len(r.devices))
	for _, d := range r.devices {
		infos = append(infos, d.GetInfo())
	}
	return infos
}

func SendResponse(conn net.Conn, response RegistrationResponse) error {
	data, err := json.Marshal(response)
	if err != nil {
		return err
	}
	_, err = conn.Write(append(data, '\n'))
	return err
}

func ParseRegistrationRequest(conn net.Conn) (*RegistrationRequest, error) {
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}

	var req RegistrationRequest
	if err := json.Unmarshal(buf[:n], &req); err != nil {
		return nil, fmt.Errorf("invalid registration request: %v", err)
	}

	if req.DeviceID == "" {
		return nil, fmt.Errorf("device_id is required")
	}

	return &req, nil
}
