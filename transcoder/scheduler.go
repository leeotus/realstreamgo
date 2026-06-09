package transcoder

import (
	"log"
	"os"
	"sync"
	"syscall"
	"time"
)

// Scheduler manages active transcoding tasks with a fair time-slicing strategy.
// It ensures that no single task monopolizes the GPU by pausing tasks that have
// built enough buffer and resuming tasks that are starving.
type Scheduler struct {
	mu          sync.Mutex
	mgr         *Manager
	maxActive   int           // max simultaneously running ffmpeg processes
	bufferGoal  int           // segments ahead of playback before pausing
	tickInterval time.Duration
	stopCh      chan struct{}
}

func NewScheduler(mgr *Manager, maxActive, bufferGoal int) *Scheduler {
	if maxActive <= 0 {
		maxActive = 3
	}
	if bufferGoal <= 0 {
		bufferGoal = 5
	}
	return &Scheduler{
		mgr:          mgr,
		maxActive:    maxActive,
		bufferGoal:   bufferGoal,
		tickInterval: 500 * time.Millisecond,
		stopCh:       make(chan struct{}),
	}
}

func (s *Scheduler) Start() {
	go s.loop()
}

func (s *Scheduler) Stop() {
	close(s.stopCh)
}

// loop periodically evaluates which tasks should be running vs paused.
func (s *Scheduler) loop() {
	ticker := time.NewTicker(s.tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.rebalance()
		}
	}
}

// rebalance decides which tasks run and which pause based on buffer status.
func (s *Scheduler) rebalance() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.mgr.mu.RLock()
	tasks := make([]*Task, 0, len(s.mgr.tasks))
	for _, t := range s.mgr.tasks {
		t.mu.RLock()
		if t.State == StateRunning {
			tasks = append(tasks, t)
		}
		t.mu.RUnlock()
	}
	s.mgr.mu.RUnlock()

	if len(tasks) == 0 {
		return
	}

	// Categorize: starving (buffer < 2) vs satisfied (buffer >= bufferGoal)
	type taskInfo struct {
		task       *Task
		buffer     int  // segments available ahead of client position
		isActive   bool // ffmpeg process currently running (not SIGSTOP'd)
	}

	infos := make([]taskInfo, 0, len(tasks))
	for _, t := range tasks {
		buf := t.getBufferAhead()
		active := !t.isPaused()
		infos = append(infos, taskInfo{task: t, buffer: buf, isActive: active})
	}

	// Count currently active (non-paused) tasks
	activeCount := 0
	for _, info := range infos {
		if info.isActive {
			activeCount++
		}
	}

	// Step 1: Pause tasks with enough buffer to free slots
	for i := range infos {
		if activeCount <= s.maxActive {
			break
		}
		if infos[i].isActive && infos[i].buffer >= s.bufferGoal {
			s.pauseTask(infos[i].task)
			infos[i].isActive = false
			activeCount--
			log.Printf("[scheduler] paused task %s (buffer=%d)", infos[i].task.ID, infos[i].buffer)
		}
	}

	// Step 2: Resume starving tasks (buffer < 2) if we have slots
	for i := range infos {
		if activeCount >= s.maxActive {
			break
		}
		if !infos[i].isActive && infos[i].buffer < 2 {
			s.resumeTask(infos[i].task)
			infos[i].isActive = true
			activeCount++
			log.Printf("[scheduler] resumed task %s (buffer=%d, starving)", infos[i].task.ID, infos[i].buffer)
		}
	}

	// Step 3: Resume any paused task if still have free slots
	for i := range infos {
		if activeCount >= s.maxActive {
			break
		}
		if !infos[i].isActive {
			s.resumeTask(infos[i].task)
			infos[i].isActive = true
			activeCount++
			log.Printf("[scheduler] resumed task %s (buffer=%d, free slot)", infos[i].task.ID, infos[i].buffer)
		}
	}
}

func (s *Scheduler) pauseTask(t *Task) {
	t.mu.RLock()
	cmd := t.cmd
	t.mu.RUnlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	cmd.Process.Signal(syscall.SIGSTOP)
	t.mu.Lock()
	t.paused = true
	t.mu.Unlock()
}

func (s *Scheduler) resumeTask(t *Task) {
	t.mu.RLock()
	cmd := t.cmd
	t.mu.RUnlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	cmd.Process.Signal(syscall.SIGCONT)
	t.mu.Lock()
	t.paused = false
	t.mu.Unlock()
}

// OnSegmentRequested is called when a client fetches a segment, updating playback position.
func (s *Scheduler) OnSegmentRequested(taskID string, segIndex int) {
	s.mgr.mu.RLock()
	task, ok := s.mgr.tasks[taskID]
	s.mgr.mu.RUnlock()
	if !ok {
		return
	}

	task.mu.Lock()
	if segIndex > task.clientPos {
		task.clientPos = segIndex
	}
	task.lastAccess = time.Now()
	task.mu.Unlock()
}

// countSegmentsOnDisk counts how many segments exist on disk for a task.
func countSegmentsOnDisk(dir string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	count := 0
	for _, e := range entries {
		if !e.IsDir() && len(e.Name()) > 4 && e.Name()[len(e.Name())-3:] == ".ts" {
			count++
		}
	}
	return count
}
