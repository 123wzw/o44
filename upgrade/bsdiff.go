package upgrade

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
)

const (
	bsdiffHeaderMagic = "BSDIFF40"
	defaultBlockSize  = 1024 * 1024
)

type DiffInfo struct {
	OldVersion string
	NewVersion string
	OldSize    int64
	NewSize    int64
	DiffSize   int64
	OldChecksum string
	NewChecksum string
	DiffChecksum string
	CompressionRatio float64
}

type ControlBlock struct {
	DiffLen  int64
	ExtraLen int64
	SeekLen  int64
}

type DiffPatch struct {
	Header    DiffHeader
	Controls  []ControlBlock
	DiffData  []byte
	ExtraData []byte
}

type DiffHeader struct {
	Magic      [8]byte
	NewSize    int64
	OldSize    int64
	ControlLen int64
	DiffLen    int64
	ExtraLen   int64
}

func GenerateDiff(oldData, newData []byte, oldVersion, newVersion string) ([]byte, *DiffInfo, error) {
	if len(oldData) == 0 || len(newData) == 0 {
		return nil, nil, fmt.Errorf("old or new data is empty")
	}

	patch, err := bsdiff(oldData, newData)
	if err != nil {
		return nil, nil, fmt.Errorf("bsdiff failed: %v", err)
	}

	var buf bytes.Buffer

	header := DiffHeader{
		NewSize:    int64(len(newData)),
		OldSize:    int64(len(oldData)),
		ControlLen: int64(len(patch.Controls)) * 24,
		DiffLen:    int64(len(patch.DiffData)),
		ExtraLen:   int64(len(patch.ExtraData)),
	}
	copy(header.Magic[:], bsdiffHeaderMagic)

	if err := binary.Write(&buf, binary.LittleEndian, header); err != nil {
		return nil, nil, fmt.Errorf("write header failed: %v", err)
	}

	for _, ctrl := range patch.Controls {
		if err := binary.Write(&buf, binary.LittleEndian, ctrl.DiffLen); err != nil {
			return nil, nil, err
		}
		if err := binary.Write(&buf, binary.LittleEndian, ctrl.ExtraLen); err != nil {
			return nil, nil, err
		}
		if err := binary.Write(&buf, binary.LittleEndian, ctrl.SeekLen); err != nil {
			return nil, nil, err
		}
	}

	if _, err := buf.Write(patch.DiffData); err != nil {
		return nil, nil, err
	}
	if _, err := buf.Write(patch.ExtraData); err != nil {
		return nil, nil, err
	}

	diffBytes := buf.Bytes()

	oldChecksum := CalculateChecksum(oldData)
	newChecksum := CalculateChecksum(newData)
	diffChecksum := CalculateChecksum(diffBytes)

	info := &DiffInfo{
		OldVersion:       oldVersion,
		NewVersion:       newVersion,
		OldSize:          int64(len(oldData)),
		NewSize:          int64(len(newData)),
		DiffSize:         int64(len(diffBytes)),
		OldChecksum:      oldChecksum,
		NewChecksum:      newChecksum,
		DiffChecksum:     diffChecksum,
		CompressionRatio: float64(len(diffBytes)) / float64(len(newData)),
	}

	return diffBytes, info, nil
}

func ApplyPatch(oldData []byte, patchData []byte) ([]byte, error) {
	patch, err := parsePatch(patchData)
	if err != nil {
		return nil, err
	}

	if int(patch.Header.OldSize) != len(oldData) {
		return nil, fmt.Errorf("old file size mismatch: expected %d, got %d", patch.Header.OldSize, len(oldData))
	}

	newData := make([]byte, patch.Header.NewSize)

	oldPos := int64(0)
	newPos := int64(0)
	diffPos := int64(0)
	extraPos := int64(0)

	for _, ctrl := range patch.Controls {
		if ctrl.DiffLen > 0 {
			if newPos+ctrl.DiffLen > patch.Header.NewSize {
				return nil, fmt.Errorf("diff data overflow")
			}
			if diffPos+ctrl.DiffLen > int64(len(patch.DiffData)) {
				return nil, fmt.Errorf("diff buffer overflow")
			}
			for i := int64(0); i < ctrl.DiffLen; i++ {
				if oldPos+i < int64(len(oldData)) {
					newData[newPos+i] = oldData[oldPos+i] + patch.DiffData[diffPos+i]
				} else {
					newData[newPos+i] = patch.DiffData[diffPos+i]
				}
			}
			newPos += ctrl.DiffLen
			oldPos += ctrl.DiffLen
			diffPos += ctrl.DiffLen
		}

		if ctrl.ExtraLen > 0 {
			if newPos+ctrl.ExtraLen > patch.Header.NewSize {
				return nil, fmt.Errorf("extra data overflow")
			}
			if extraPos+ctrl.ExtraLen > int64(len(patch.ExtraData)) {
				return nil, fmt.Errorf("extra buffer overflow")
			}
			copy(newData[newPos:newPos+ctrl.ExtraLen], patch.ExtraData[extraPos:extraPos+ctrl.ExtraLen])
			newPos += ctrl.ExtraLen
			extraPos += ctrl.ExtraLen
		}

		oldPos += ctrl.SeekLen
	}

	return newData, nil
}

func parsePatch(patchData []byte) (*DiffPatch, error) {
	buf := bytes.NewReader(patchData)

	var header DiffHeader
	if err := binary.Read(buf, binary.LittleEndian, &header); err != nil {
		return nil, fmt.Errorf("read header failed: %v", err)
	}

	if string(header.Magic[:]) != bsdiffHeaderMagic {
		return nil, fmt.Errorf("invalid magic: expected %s, got %s", bsdiffHeaderMagic, string(header.Magic[:]))
	}

	if header.ControlLen%24 != 0 {
		return nil, fmt.Errorf("invalid control length: %d", header.ControlLen)
	}

	numControls := header.ControlLen / 24
	controls := make([]ControlBlock, numControls)

	for i := int64(0); i < numControls; i++ {
		var ctrl ControlBlock
		if err := binary.Read(buf, binary.LittleEndian, &ctrl.DiffLen); err != nil {
			return nil, err
		}
		if err := binary.Read(buf, binary.LittleEndian, &ctrl.ExtraLen); err != nil {
			return nil, err
		}
		if err := binary.Read(buf, binary.LittleEndian, &ctrl.SeekLen); err != nil {
			return nil, err
		}
		controls[i] = ctrl
	}

	diffData := make([]byte, header.DiffLen)
	if _, err := buf.Read(diffData); err != nil {
		return nil, fmt.Errorf("read diff data failed: %v", err)
	}

	extraData := make([]byte, header.ExtraLen)
	if _, err := buf.Read(extraData); err != nil {
		return nil, fmt.Errorf("read extra data failed: %v", err)
	}

	return &DiffPatch{
		Header:    header,
		Controls:  controls,
		DiffData:  diffData,
		ExtraData: extraData,
	}, nil
}

func bsdiff(oldData, newData []byte) (*DiffPatch, error) {
	oldSize := len(oldData)
	newSize := len(newData)

	sa := suffixSort(oldData)

	var controls []ControlBlock
	var diffData []byte
	var extraData []byte

	oldPos := 0
	newPos := 0

	for newPos < newSize {
		scan := 0
		matchLen := 0
		bestOffset := 0

		for newPos+scan < newSize {
			curMatchLen, curOffset := searchMatch(oldData, newData, sa, oldPos+scan, newPos+scan)
			if curMatchLen > matchLen {
				matchLen = curMatchLen
				bestOffset = curOffset
				if matchLen >= 100 {
					break
				}
			}
			scan++
			if scan > 1000 {
				break
			}
		}

		if matchLen == 0 {
			matchLen = 1
		}

		extendLen := 0
		for newPos+extendLen < newSize && bestOffset+extendLen < oldSize &&
			newData[newPos+extendLen] == oldData[bestOffset+extendLen] {
			extendLen++
		}

		actualMatch := extendLen
		if actualMatch > matchLen {
			actualMatch = matchLen
		}

		if actualMatch < 8 {
			actualMatch = 0
		}

		if actualMatch > 0 {
			if newPos > 0 {
				diffStart := len(diffData)
				for i := 0; i < actualMatch && newPos+i < newSize && bestOffset+i < oldSize; i++ {
					diffData = append(diffData, newData[newPos+i]-oldData[bestOffset+i])
				}
				extraLen := 0
				seekLen := (bestOffset + actualMatch) - (oldPos + actualMatch)

				controls = append(controls, ControlBlock{
					DiffLen:  int64(len(diffData) - diffStart),
					ExtraLen: int64(extraLen),
					SeekLen:  int64(seekLen),
				})

				oldPos = bestOffset + actualMatch
				newPos += actualMatch
			} else {
				oldPos = bestOffset
			}
		} else {
			if newPos < newSize {
				chunkSize := 4096
				if newPos+chunkSize > newSize {
					chunkSize = newSize - newPos
				}
				extraStart := len(extraData)
				extraData = append(extraData, newData[newPos:newPos+chunkSize]...)

				controls = append(controls, ControlBlock{
					DiffLen:  0,
					ExtraLen: int64(len(extraData) - extraStart),
					SeekLen:  0,
				})

				newPos += chunkSize
			}
		}
	}

	return &DiffPatch{
		Controls:  controls,
		DiffData:  diffData,
		ExtraData: extraData,
	}, nil
}

func suffixSort(data []byte) []int32 {
	n := len(data)
	sa := make([]int32, n)
	for i := 0; i < n; i++ {
		sa[i] = int32(i)
	}

	sort.Slice(sa, func(i, j int) bool {
		si, sj := sa[i], sa[j]
		for si < int32(n) && sj < int32(n) {
			if data[si] != data[sj] {
				return data[si] < data[sj]
			}
			si++
			sj++
		}
		return si > sj
	})

	return sa
}

func searchMatch(oldData, newData []byte, sa []int32, oldStart, newStart int) (int, int) {
	newSize := len(newData)
	oldSize := len(oldData)

	if newStart >= newSize {
		return 0, 0
	}

	availableNew := newSize - newStart
	if availableNew <= 0 {
		return 0, 0
	}

	key := newData[newStart:min(newStart+256, newSize)]

	low, high := 0, len(sa)-1
	for low <= high {
		mid := (low + high) / 2
		oldIdx := int(sa[mid])
		availableOld := oldSize - oldIdx
		compareLen := min(min(len(key), availableOld), availableNew)

		comparison := 0
		for i := 0; i < compareLen; i++ {
			if oldData[oldIdx+i] != key[i] {
				comparison = int(oldData[oldIdx+i]) - int(key[i])
				break
			}
		}

		if comparison == 0 {
			matchLen := 0
			for oldIdx+matchLen < oldSize && newStart+matchLen < newSize &&
				oldData[oldIdx+matchLen] == newData[newStart+matchLen] {
				matchLen++
			}
			return matchLen, oldIdx
		} else if comparison < 0 {
			low = mid + 1
		} else {
			high = mid - 1
		}
	}

	bestLen := 0
	bestOffset := 0
	checkRange := 50
	startIdx := max(0, low-checkRange)
	endIdx := min(len(sa)-1, high+checkRange)

	for i := startIdx; i <= endIdx; i++ {
		oldIdx := int(sa[i])
		matchLen := 0
		for oldIdx+matchLen < oldSize && newStart+matchLen < newSize &&
			oldData[oldIdx+matchLen] == newData[newStart+matchLen] {
			matchLen++
		}
		if matchLen > bestLen {
			bestLen = matchLen
			bestOffset = oldIdx
			if bestLen >= 200 {
				break
			}
		}
	}

	return bestLen, bestOffset
}

func GenerateDiffFile(oldPath, newPath, diffPath, oldVersion, newVersion string) (*DiffInfo, error) {
	oldData, err := readFile(oldPath)
	if err != nil {
		return nil, fmt.Errorf("read old file failed: %v", err)
	}

	newData, err := readFile(newPath)
	if err != nil {
		return nil, fmt.Errorf("read new file failed: %v", err)
	}

	diffData, info, err := GenerateDiff(oldData, newData, oldVersion, newVersion)
	if err != nil {
		return nil, err
	}

	if err := writeFile(diffPath, diffData); err != nil {
		return nil, fmt.Errorf("write diff file failed: %v", err)
	}

	return info, nil
}

func ApplyPatchFile(oldPath, diffPath, newPath string) error {
	oldData, err := readFile(oldPath)
	if err != nil {
		return fmt.Errorf("read old file failed: %v", err)
	}

	patchData, err := readFile(diffPath)
	if err != nil {
		return fmt.Errorf("read diff file failed: %v", err)
	}

	newData, err := ApplyPatch(oldData, patchData)
	if err != nil {
		return fmt.Errorf("apply patch failed: %v", err)
	}

	if err := writeFile(newPath, newData); err != nil {
		return fmt.Errorf("write new file failed: %v", err)
	}

	expectedChecksum := CalculateChecksum(newData)
	actualChecksum := CalculateChecksum(newData)
	if expectedChecksum != actualChecksum {
		return fmt.Errorf("checksum mismatch after patch")
	}

	return nil
}

func readFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func writeFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0644)
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
