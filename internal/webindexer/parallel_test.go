package webindexer

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type parallelSource struct {
	entered chan string
	release chan struct{}
	root    []*Item
}

func (s *parallelSource) Read(path string) ([]*Item, bool, error) {
	if path == "/root" {
		return s.root, false, nil
	}
	s.entered <- path
	<-s.release
	return []*Item{{Name: "file.txt", Size: 2, LastModified: time.Unix(100, 0)}}, false, nil
}

func (s *parallelSource) Write(Data, string) error     { return nil }
func (s *parallelSource) EnsureDirExists(string) error { return nil }

type parallelTarget struct {
	mu      sync.Mutex
	written map[string]bool
}

func (t *parallelTarget) Read(string) ([]*Item, bool, error) { return nil, false, nil }
func (t *parallelTarget) EnsureDirExists(string) error       { return nil }

func (t *parallelTarget) Write(data Data, _ string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if data.Path == "/root" && (!t.written["/root/a"] || !t.written["/root/b"]) {
		return fmt.Errorf("root index written before child indexes")
	}
	t.written[data.Path] = true
	return nil
}

func TestGenerateParallelRootBranches(t *testing.T) {
	source := &parallelSource{
		entered: make(chan string, 2),
		release: make(chan struct{}),
		root:    []*Item{{Name: "a/", IsDir: true}, {Name: "b/", IsDir: true}},
	}
	target := &parallelTarget{written: make(map[string]bool)}
	indexer := Indexer{
		Source: source,
		Target: target,
		Cfg: Config{
			BasePath:  "/root",
			IndexFile: "index.html",
			Recursive: true,
			Workers:   2,
		},
	}

	done := make(chan error, 1)
	go func() { done <- indexer.Generate(nil, "/root") }()
	released := false
	defer func() {
		if !released {
			close(source.release)
		}
	}()
	for range 2 {
		select {
		case <-source.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("root branches did not start concurrently")
		}
	}
	close(source.release)
	released = true
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, item := range source.root {
		if item.Size != 2 || !item.HasMetadata {
			t.Fatalf("child metadata was not propagated: %+v", item)
		}
	}
}
