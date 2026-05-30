package upgrade

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
)

type ChecksumType int

const (
	ChecksumMD5 ChecksumType = iota
	ChecksumSHA256
)

type VerificationResult struct {
	Success   bool   `json:"success"`
	Expected  string `json:"expected"`
	Actual    string `json:"actual"`
	Algorithm string `json:"algorithm"`
}

func CalculateChecksum(data []byte) string {
	hash := md5.Sum(data)
	return hex.EncodeToString(hash[:])
}

func CalculateChecksumWithType(data []byte, checksumType ChecksumType) string {
	switch checksumType {
	case ChecksumMD5:
		hash := md5.Sum(data)
		return hex.EncodeToString(hash[:])
	case ChecksumSHA256:
		hash := sha256.Sum256(data)
		return hex.EncodeToString(hash[:])
	default:
		hash := md5.Sum(data)
		return hex.EncodeToString(hash[:])
	}
}

func CalculateFileChecksum(filePath string) (string, error) {
	return CalculateFileChecksumWithType(filePath, ChecksumMD5)
}

func CalculateFileChecksumWithType(filePath string, checksumType ChecksumType) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("failed to open file: %v", err)
	}
	defer file.Close()

	var hash interface {
		io.Writer
		Sum([]byte) []byte
	}

	switch checksumType {
	case ChecksumMD5:
		hash = md5.New()
	case ChecksumSHA256:
		hash = sha256.New()
	default:
		hash = md5.New()
	}

	if _, err := io.Copy(hash, file); err != nil {
		return "", fmt.Errorf("failed to calculate checksum: %v", err)
	}

	return hex.EncodeToString(hash.Sum(nil)), nil
}

func VerifyChecksum(data []byte, expectedChecksum string) *VerificationResult {
	actual := CalculateChecksum(data)
	return &VerificationResult{
		Success:   actual == expectedChecksum,
		Expected:  expectedChecksum,
		Actual:    actual,
		Algorithm: "MD5",
	}
}

func VerifyChecksumWithType(data []byte, expectedChecksum string, checksumType ChecksumType) *VerificationResult {
	actual := CalculateChecksumWithType(data, checksumType)
	algoName := "MD5"
	if checksumType == ChecksumSHA256 {
		algoName = "SHA256"
	}
	return &VerificationResult{
		Success:   actual == expectedChecksum,
		Expected:  expectedChecksum,
		Actual:    actual,
		Algorithm: algoName,
	}
}

func VerifyFileChecksum(filePath, expectedChecksum string) (*VerificationResult, error) {
	actual, err := CalculateFileChecksum(filePath)
	if err != nil {
		return nil, err
	}
	return &VerificationResult{
		Success:   actual == expectedChecksum,
		Expected:  expectedChecksum,
		Actual:    actual,
		Algorithm: "MD5",
	}, nil
}

func VerifyFileChecksumWithType(filePath, expectedChecksum string, checksumType ChecksumType) (*VerificationResult, error) {
	actual, err := CalculateFileChecksumWithType(filePath, checksumType)
	if err != nil {
		return nil, err
	}
	algoName := "MD5"
	if checksumType == ChecksumSHA256 {
		algoName = "SHA256"
	}
	return &VerificationResult{
		Success:   actual == expectedChecksum,
		Expected:  expectedChecksum,
		Actual:    actual,
		Algorithm: algoName,
	}, nil
}

func VerifyChunk(chunk ChunkInfo) *VerificationResult {
	return VerifyChecksum(chunk.Data, chunk.Checksum)
}

type ChecksumVerifier struct {
	checksumType ChecksumType
}

func NewChecksumVerifier(checksumType ChecksumType) *ChecksumVerifier {
	return &ChecksumVerifier{
		checksumType: checksumType,
	}
}

func (cv *ChecksumVerifier) Calculate(data []byte) string {
	return CalculateChecksumWithType(data, cv.checksumType)
}

func (cv *ChecksumVerifier) CalculateFile(filePath string) (string, error) {
	return CalculateFileChecksumWithType(filePath, cv.checksumType)
}

func (cv *ChecksumVerifier) Verify(data []byte, expected string) *VerificationResult {
	return VerifyChecksumWithType(data, expected, cv.checksumType)
}

func (cv *ChecksumVerifier) VerifyFile(filePath, expected string) (*VerificationResult, error) {
	return VerifyFileChecksumWithType(filePath, expected, cv.checksumType)
}

type UpgradePackageVerifier struct {
	filePath   string
	checksum   string
	totalChunks int
	chunkSize  int
	verifiedChunks map[int]bool
	mu         sync.Mutex
}

func NewUpgradePackageVerifier(filePath, checksum string, totalChunks, chunkSize int) *UpgradePackageVerifier {
	return &UpgradePackageVerifier{
		filePath:       filePath,
		checksum:       checksum,
		totalChunks:    totalChunks,
		chunkSize:      chunkSize,
		verifiedChunks: make(map[int]bool),
	}
}

func (v *UpgradePackageVerifier) VerifyChunk(chunk ChunkInfo) bool {
	result := VerifyChunk(chunk)
	if result.Success {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.verifiedChunks[chunk.ChunkIndex] = true
	}
	return result.Success
}

func (v *UpgradePackageVerifier) IsComplete() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.verifiedChunks) == v.totalChunks
}

func (v *UpgradePackageVerifier) GetMissingChunks() []int {
	v.mu.Lock()
	defer v.mu.Unlock()
	missing := make([]int, 0)
	for i := 0; i < v.totalChunks; i++ {
		if !v.verifiedChunks[i] {
			missing = append(missing, i)
		}
	}
	return missing
}

func (v *UpgradePackageVerifier) VerifyCompleteFile() (*VerificationResult, error) {
	return VerifyFileChecksum(v.filePath, v.checksum)
}
