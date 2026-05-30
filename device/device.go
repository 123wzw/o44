package device

import (
	"net"
	"sync"
	"time"
)

type DeviceInfo struct {
	DeviceID      string
	IPAddress     string
	Port          int
	Version       string
	HardwareModel string
	Status        string
	LastHeartbeat time.Time
	conn          net.Conn
}

type Device struct {
	mu   sync.RWMutex
	info *DeviceInfo
}

func NewDevice(deviceID, version, hardwareModel string, conn net.Conn) *Device {
	ip, port := getAddressFromConn(conn)
	return &Device{
		info: &DeviceInfo{
			DeviceID:      deviceID,
			IPAddress:     ip,
			Port:          port,
			Version:       version,
			HardwareModel: hardwareModel,
			Status:        "ONLINE",
			LastHeartbeat: time.Now(),
			conn:          conn,
		},
	}
}

func getAddressFromConn(conn net.Conn) (string, int) {
	addr := conn.RemoteAddr().(*net.TCPAddr)
	return addr.IP.String(), addr.Port
}

func (d *Device) GetInfo() DeviceInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()
	info := *d.info
	return info
}

func (d *Device) UpdateHeartbeat() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.info.LastHeartbeat = time.Now()
	d.info.Status = "ONLINE"
}

func (d *Device) IsOnline(timeout time.Duration) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return time.Since(d.info.LastHeartbeat) < timeout
}

func (d *Device) SetStatus(status string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.info.Status = status
}

func (d *Device) SetVersion(version string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.info.Version = version
}

func (d *Device) GetConn() net.Conn {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.info.conn
}

func (d *Device) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.info.conn != nil {
		return d.info.conn.Close()
	}
	return nil
}
