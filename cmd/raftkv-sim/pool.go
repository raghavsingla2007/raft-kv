package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"

	"github.com/raghavsingla2007/raft-kv/internal/sim"
)

// runPool runs jobs on a pool of worker processes (this binary with
// -worker) and calls onResult for every result, from one goroutine at a
// time. Every run is independent and single-threaded; the pool only spreads
// them over the cores. A worker that dies (a crash the run's recover could
// not catch) turns its job into a PANIC result and is replaced.
func runPool(jobs []job, workers int, workerArgs []string, onResult func(sim.RunResult)) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	queue := make(chan job)
	var mu sync.Mutex
	report := func(r sim.RunResult) {
		mu.Lock()
		defer mu.Unlock()
		onResult(r)
	}
	var wg sync.WaitGroup
	for range min(workers, len(jobs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			serveQueue(self, workerArgs, queue, report)
		}()
	}
	for _, j := range jobs {
		queue <- j
	}
	close(queue)
	wg.Wait()
	return nil
}

// workerEnv is set in the environment of every worker process.
const workerEnv = "RAFTKV_SIM_WORKER"

// worker is one running worker process.
type worker struct {
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    *bufio.Scanner
	stderr *tailBuffer
}

func startWorker(self string, args []string) (*worker, error) {
	cmd := exec.Command(self, append([]string{"-worker"}, args...)...)
	// The variable lets a test binary act as a worker (see main_test.go);
	// the real binary ignores it.
	cmd.Env = append(os.Environ(), workerEnv+"=1")
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	w := &worker{cmd: cmd, in: in, out: bufio.NewScanner(out), stderr: &tailBuffer{max: 8 << 10}}
	w.out.Buffer(make([]byte, 64<<10), 64<<20)
	cmd.Stderr = w.stderr
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *worker) stop() {
	w.in.Close()
	_ = w.cmd.Wait()
}

// serveQueue feeds jobs from queue to one worker process at a time. A job
// whose worker could not start or died becomes a PANIC result, so a broken
// worker never stalls the queue.
func serveQueue(self string, args []string, queue <-chan job, report func(sim.RunResult)) {
	var w *worker
	defer func() {
		if w != nil {
			w.stop()
		}
	}()
	for j := range queue {
		if w == nil {
			var err error
			if w, err = startWorker(self, args); err != nil {
				report(sim.RunResult{Seed: j.Seed, Profile: j.Profile, Knob: j.Knob, EndToEndOnly: j.EndToEndOnly, Category: sim.CategoryPanic,
					Detail: "worker process did not start", Error: err.Error()})
				w = nil
				continue
			}
		}
		res, err := w.do(j)
		if err != nil {
			w.stop()
			res = sim.RunResult{Seed: j.Seed, Profile: j.Profile, Knob: j.Knob, EndToEndOnly: j.EndToEndOnly, Category: sim.CategoryPanic,
				Detail: "worker process died", Error: fmt.Sprintf("%v; worker stderr:\n%s", err, w.stderr)}
			w = nil
		}
		report(res)
	}
}

// do sends one job to the worker and reads its result.
func (w *worker) do(j job) (sim.RunResult, error) {
	b, err := json.Marshal(j)
	if err != nil {
		return sim.RunResult{}, err
	}
	if _, err := w.in.Write(append(b, '\n')); err != nil {
		return sim.RunResult{}, err
	}
	if !w.out.Scan() {
		if err := w.out.Err(); err != nil {
			return sim.RunResult{}, err
		}
		return sim.RunResult{}, io.ErrUnexpectedEOF
	}
	var res sim.RunResult
	if err := json.Unmarshal(w.out.Bytes(), &res); err != nil {
		return sim.RunResult{}, err
	}
	if res.Seed != j.Seed || res.Profile != j.Profile || res.Knob != j.Knob || res.EndToEndOnly != j.EndToEndOnly {
		return sim.RunResult{}, fmt.Errorf("worker answered %d/%s/%s/e2e=%v for job %d/%s/%s/e2e=%v",
			res.Seed, res.Profile, res.Knob, res.EndToEndOnly, j.Seed, j.Profile, j.Knob, j.EndToEndOnly)
	}
	return res, nil
}

// tailBuffer keeps the last max bytes written to it.
type tailBuffer struct {
	mu  sync.Mutex
	max int
	b   []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if len(t.b) > t.max {
		t.b = t.b[len(t.b)-t.max:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.b)
}
