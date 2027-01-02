package otlpgateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
)

var (
	spilloverEncodeBufPool = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 1024)) },
	}
	spilloverReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, spilloverReadBufBytes) },
	}
)

func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, int64, bool, error) {
	frag, err := r.ReadSlice('\n')
	total := int64(len(frag))
	if !errors.Is(err, bufio.ErrBufferFull) {
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, total, false, err
		}
		if len(frag) > maxBytes {
			return nil, total, true, err
		}
		return bytes.TrimRight(frag, "\r\n"), total, false, err
	}

	var buf []byte
	oversized := len(frag) > maxBytes
	if !oversized {
		buf = make([]byte, len(frag), min(len(frag)*2, maxBytes))
		copy(buf, frag)
	}
	for {
		frag, err = r.ReadSlice('\n')
		total += int64(len(frag))
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else if len(frag) > 0 {
				buf = append(buf, frag...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, total, oversized, err
		}
		return bytes.TrimRight(buf, "\r\n"), total, oversized, err
	}
}

func decodeWorkItem(line []byte) (workItem, bool) {
	var item workItem
	if json.Unmarshal(line, &item) != nil {
		return workItem{}, false
	}
	switch item.Kind {
	case workKindLog, workKindTrace, workKindEvent:
		return item, true
	default:
		return workItem{}, false
	}
}

func formatSegmentName(seq uint64) string {
	return fmt.Sprintf("%s%016d%s", segmentFilePrefix, seq, segmentFileSuffix)
}

func parseSegmentSeq(name string) (uint64, bool) {
	if !strings.HasPrefix(name, segmentFilePrefix) || !strings.HasSuffix(name, segmentFileSuffix) {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, segmentFilePrefix), segmentFileSuffix)
	if len(raw) == 0 {
		return 0, false
	}
	seq, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || seq == 0 {
		return 0, false
	}
	return seq, true
}
