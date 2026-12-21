package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
)

// A durability trial has a single controller, which serializes journal access.
type effectJournal struct {
	file *os.File
	seen map[string]int
}

func openEffectJournal(path string) (*effectJournal, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	j := &effectJournal{file: file, seen: make(map[string]int)}
	lines := bufio.NewScanner(file)
	for lines.Scan() {
		j.seen[lines.Text()]++
	}
	if err := lines.Err(); err != nil {
		file.Close()
		return nil, err
	}
	return j, nil
}

func (j *effectJournal) apply(key string, dedupe bool) (bool, error) {
	if dedupe && j.seen[key] > 0 {
		return false, nil
	}
	if _, err := fmt.Fprintln(j.file, key); err != nil {
		return false, err
	}
	if err := j.file.Sync(); err != nil {
		return false, err
	}
	j.seen[key]++
	return true, nil
}

func (j *effectJournal) close() error { return j.file.Close() }

func syncAdmissionJournal(path string, jobs []durableJob) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := json.NewEncoder(f).Encode(jobs); err != nil {
		return err
	}
	return f.Sync()
}

func readAdmissionJournal(path string) ([]durableJob, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var jobs []durableJob
	err = json.NewDecoder(f).Decode(&jobs)
	return jobs, err
}
