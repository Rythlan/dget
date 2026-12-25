package dl

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
)

const stateVersion = 1

// one byte-range of the file.
type segment struct {
	Start int64
	End   int64 // inclusive

	written atomic.Int64
	done    atomic.Bool
}

// on-disk form of a segment.
type segJSON struct {
	Start   int64 `json:"start"`
	End     int64 `json:"end"`
	Written int64 `json:"written"`
	Done    bool  `json:"done"`
}

// resume metadata for one download.
type fileState struct {
	Version      int       `json:"v"`
	URL          string    `json:"url"`
	FinalURL     string    `json:"final_url,omitempty"`
	ETag         string    `json:"etag,omitempty"`
	LastModified string    `json:"last_modified,omitempty"`
	Size         int64     `json:"size"`
	Chunk        int64     `json:"chunk"`
	Segs         []segJSON `json:"segments"`
}

// current progress baked into the state.
func (m fileState) snapshot(segs []*segment) fileState {
	out := m
	out.Segs = make([]segJSON, len(segs))
	for i, s := range segs {
		w := s.written.Load()
		d := s.done.Load()
		if d {
			w = s.End - s.Start + 1
		}
		out.Segs[i] = segJSON{Start: s.Start, End: s.End, Written: w, Done: d}
	}
	return out
}

// rebuild segments from disk; the ranges must tile the file exactly.
func restoreSegments(sj []segJSON, size int64) ([]*segment, error) {
	if len(sj) == 0 {
		return nil, errors.New("state has no segments")
	}
	segs := make([]*segment, 0, len(sj))
	for i, x := range sj {
		if x.Start < 0 || x.End < x.Start || x.End >= size {
			return nil, fmt.Errorf("bad segment %d", i)
		}
		if i > 0 && x.Start != segs[i-1].End+1 {
			return nil, errors.New("non-contiguous segments")
		}
		seg := &segment{Start: x.Start, End: x.End}
		switch {
		case x.Done:
			seg.written.Store(x.End - x.Start + 1)
			seg.done.Store(true)
		case x.Written > 0:
			w := x.Written
			if max := x.End - x.Start + 1; w > max {
				w = max
			}
			seg.written.Store(w)
		}
		segs = append(segs, seg)
	}
	if segs[0].Start != 0 || segs[len(segs)-1].End != size-1 {
		return nil, errors.New("segments do not cover the whole file")
	}
	return segs, nil
}

func loadState(path string) *fileState {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var st fileState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil
	}
	return &st
}

// tmp + fsync + rename: a crash can't leave half-written state.
func saveState(path string, st fileState) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
