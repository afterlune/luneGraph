package capacitytest

import (
	"errors"
	"os"
)

type storageSample struct {
	Round         int            `json:"round"`
	Created       int            `json:"created"`
	Deleted       int            `json:"deleted"`
	Retained      int            `json:"retained_completed"`
	CreateMS      float64        `json:"create_ms"`
	DeleteMS      float64        `json:"delete_ms"`
	Resources     resourceSample `json:"resources_gc"`
	DatabaseBytes int64          `json:"database_bytes"`
}

func fileBytes(path string) (int64, error) {
	s, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return s.Size(), nil
}

func sampleStorage(path string, s *storageSample) error {
	var err error
	s.DatabaseBytes, err = fileBytes(path)
	return err
}
