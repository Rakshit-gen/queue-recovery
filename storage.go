package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type storageProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func storageClient(socket string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Network: "unix", Addr: socket, PoolSize: 1, MaxRetries: -1,
		ContextTimeoutEnabled: true, ReadTimeout: 4 * time.Second,
	})
}

func launchStorage(ctx context.Context, directory, socket, fsync string) (*storageProcess, error) {
	log, err := os.OpenFile(filepath.Join(directory, "redis.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	defer log.Close()
	appendOnly := "yes"
	if fsync == "off" {
		appendOnly, fsync = "no", "everysec"
	}
	cmd := exec.Command("redis-server", "--dir", directory, "--port", "0", "--unixsocket", socket,
		"--unixsocketperm", "700", "--save", "", "--appendonly", appendOnly,
		"--appendfsync", fsync, "--auto-aof-rewrite-percentage", "0", "--aof-load-truncated", "no")
	cmd.Stdout, cmd.Stderr = log, log
	child, err := startManagedProcess(cmd)
	if err != nil {
		return nil, err
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client := storageClient(socket)
	defer client.Close()
	for probe.Err() == nil {
		select {
		case <-child.done:
			logText, _ := os.ReadFile(log.Name())
			return nil, fmt.Errorf("test Redis exited during startup: %v\n%s", child.err, strings.TrimSpace(string(logText)))
		default:
		}
		ping, stopPing := context.WithTimeout(probe, 50*time.Millisecond)
		err := client.Ping(ping).Err()
		stopPing()
		if err == nil {
			return child, nil
		}
		waitUntil(probe, time.Now().Add(10*time.Millisecond))
	}
	_ = child.kill()
	return nil, fmt.Errorf("test Redis did not become ready: %w", probe.Err())
}

func startManagedProcess(cmd *exec.Cmd) (*storageProcess, error) {
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	child := &storageProcess{cmd: cmd, done: make(chan struct{})}
	go func() {
		child.err = cmd.Wait()
		close(child.done)
	}()
	return child, nil
}

func (p *storageProcess) kill() error {
	select {
	case <-p.done:
		return errors.New("test Redis was already stopped")
	default:
	}
	err := p.cmd.Process.Kill()
	<-p.done
	return err
}

// The durability fixture uses one pooled connection. Checking its ID rejects a
// reconnect between the batch and WAITAOF, whose scope is connection-local.
func flushAOF(ctx context.Context, client *redis.Client, connection int64) error {
	counts, err := client.Do(ctx, "WAITAOF", 1, 0, 3000).Int64Slice()
	if err != nil {
		return fmt.Errorf("WAITAOF requires Redis 7.2+ with AOF enabled: %w", err)
	}
	if len(counts) != 2 || counts[0] != 1 {
		return fmt.Errorf("AOF checkpoint did not fsync locally: %v", counts)
	}
	id, err := client.ClientID(ctx).Result()
	if err != nil || id != connection {
		return fmt.Errorf("checkpoint connection changed or failed: %v", err)
	}
	return nil
}

func copyAOFCheckpoint(source, destination string) error {
	if err := os.Mkdir(destination, 0700); err != nil {
		return err
	}
	// Only the quiescent AOF files are copied. The fixture disables rewrites.
	return os.CopyFS(filepath.Join(destination, "appendonlydir"), os.DirFS(filepath.Join(source, "appendonlydir")))
}
