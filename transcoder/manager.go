package transcoder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type TaskState string

const (
	StateQueued    TaskState = "queued"
	StateRunning   TaskState = "running"
	StateCompleted TaskState = "completed"
	StateFailed    TaskState = "failed"
	StateCancelled TaskState = "cancelled"
)

type Task struct {
	ID        string    `json:"id"`
	InputFile string    `json:"input_file"`
	State     TaskState `json:"state"`
	Error     string    `json:"error,omitempty"`
	StartTime time.Time `json:"start_time"`
	CreatedAt time.Time `json:"created_at"`
	IsHDR     bool      `json:"is_hdr"`

	mu     sync.RWMutex
	cmd    *exec.Cmd
	cancel context.CancelFunc

	cacheKey    string
	hlSDir      string
	m3u8Content string
	segments    map[int][]byte
	m3u8Mu      sync.RWMutex

	// scheduler fields
	paused     bool
	clientPos  int       // last segment index requested by client
	lastAccess time.Time // last time client requested a segment
}

func (t *Task) isPaused() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.paused
}

// getBufferAhead returns how many segments are available ahead of the client's position.
func (t *Task) getBufferAhead() int {
	t.mu.RLock()
	clientPos := t.clientPos
	dir := t.hlSDir
	t.mu.RUnlock()
	totalOnDisk := countSegmentsOnDisk(dir)
	buffer := totalOnDisk - clientPos - 1
	if buffer < 0 {
		return 0
	}
	return buffer
}

type Config struct {
	CacheDir    string
	SegmentTime int
	FFmpegBin   string
	FFprobeBin  string
	MaxWorkers  int // max concurrent transcode tasks (queued)
	MaxActive   int // max simultaneously running ffmpeg processes (not paused)
	BufferGoal  int // segments ahead of playback before scheduler pauses a task
}

type Manager struct {
	config     *Config
	tasks      map[string]*Task // taskID -> task
	byCacheKey map[string]*Task // inputURL hash -> task (dedup)
	mu         sync.RWMutex

	// worker pool
	slotCh chan struct{}

	Scheduler *Scheduler
}

func NewManager(cfg *Config) *Manager {
	os.MkdirAll(cfg.CacheDir, 0755)
	if cfg.FFprobeBin == "" {
		cfg.FFprobeBin = "ffprobe"
	}
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = 2
	}
	m := &Manager{
		config: cfg,
		tasks:      make(map[string]*Task),
		byCacheKey: make(map[string]*Task),
		slotCh:     make(chan struct{}, cfg.MaxWorkers),
	}
	m.Scheduler = NewScheduler(m, cfg.MaxActive, cfg.BufferGoal)
	m.Scheduler.Start()
	return m
}

// cacheKey generates a stable key from input url.
// @note 相同的URL会有相同的cacheKey，这样就不用重复转码了
func cacheKey(inputFile string) string {
	h := sha256.Sum256([]byte(inputFile))
	return hex.EncodeToString(h[:])[:16]
}

// StartTask creates or reuses a transcoding task.
func (m *Manager) StartTask(inputFile string, seekTo float64) (*Task, error) {
	key := cacheKey(inputFile)

	// 1. If already running/queued/completed in memory, reuse
	m.mu.RLock()
	if t, ok := m.byCacheKey[key]; ok {
		m.mu.RUnlock()
		return t, nil
	}
	m.mu.RUnlock()

	// 2. Check disk cache (only if no running task)
	// 是否有缓存好的切片
	if cached := m.loadFromDiskCache(key, inputFile); cached != nil {
		return cached, nil
	}

	// 3. Validate input
	// @note 这里暂时使用minio作为输入源
	if !isHTTPURL(inputFile) {
		// 如果传入的是本地文件，需要检查文件是否存在
		if _, err := os.Stat(inputFile); os.IsNotExist(err) {
			return nil, fmt.Errorf("input file not found: %s", inputFile)
		}
	}

	taskID := fmt.Sprintf("%08d", time.Now().UnixNano()%100000000)
	taskDir := filepath.Join(m.config.CacheDir, key)

	task := &Task{
		ID:        taskID,
		InputFile: inputFile,
		State:     StateQueued,
		CreatedAt: time.Now(),
		cacheKey:  key,
		hlSDir:    taskDir,
		segments:  make(map[int][]byte),
	}

	m.mu.Lock()
	// Double-check after acquiring write lock
	if existing, ok := m.byCacheKey[key]; ok {
		m.mu.Unlock()
		return existing, nil
	}
	m.tasks[taskID] = task
	m.byCacheKey[key] = task
	m.mu.Unlock()

	// Queue for worker slot
	go func() {
		m.slotCh <- struct{}{} // acquire slot
		defer func() { <-m.slotCh }()

		m.runTranscode(task)
	}()

	return task, nil
}

func (m *Manager) GetTask(taskID string) (*Task, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	task, ok := m.tasks[taskID]
	return task, ok
}

func (m *Manager) StopTask(taskID string) error {
	m.mu.RLock()
	task, ok := m.tasks[taskID]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("task not found")
	}
	task.mu.Lock()
	if task.cancel != nil {
		task.cancel()
	}
	task.State = StateCancelled
	task.mu.Unlock()
	return nil
}

func (m *Manager) StopAll() {
	m.Scheduler.Stop()
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, t := range m.tasks {
		t.mu.Lock()
		if t.cancel != nil {
			t.cancel()
		}
		t.mu.Unlock()
	}
}

func (t *Task) GetM3U8() string {
	t.m3u8Mu.RLock()
	defer t.m3u8Mu.RUnlock()
	return t.m3u8Content
}

// GetLiveM3U8 reads the m3u8 file directly from disk, capturing the latest
// state even while ffmpeg is still appending segments. Falls back to memory cache.
func (t *Task) GetLiveM3U8() string {
	m3u8Path := filepath.Join(t.hlSDir, "stream.m3u8")
	data, err := os.ReadFile(m3u8Path)
	if err == nil && len(data) > 0 {
		return string(data)
	}
	return t.GetM3U8()
}

func (t *Task) HLSDir() string { return t.hlSDir }

func (t *Task) GetSegment(seqNum int) ([]byte, bool) {
	t.m3u8Mu.RLock()
	data, ok := t.segments[seqNum] // 先查内存缓存，如果内存缓存有的话，则直接返回分片
	t.m3u8Mu.RUnlock()
	if ok {
		return data, true
	}
	segPath := filepath.Join(t.hlSDir, fmt.Sprintf("seg_%04d.ts", seqNum))
	f, err := os.Open(segPath)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	data, err = io.ReadAll(f)
	if err != nil {
		return nil, false
	}
	t.m3u8Mu.Lock()
	t.segments[seqNum] = data
	t.m3u8Mu.Unlock()
	return data, true
}

// loadFromDiskCache tries to load a completed cache from disk.
func (m *Manager) loadFromDiskCache(key, inputFile string) *Task {
	taskDir := filepath.Join(m.config.CacheDir, key)
	m3u8Path := filepath.Join(taskDir, "stream.m3u8")

	// Check if m3u8 exists on disk
	if _, err := os.Stat(m3u8Path); os.IsNotExist(err) {
		return nil
	}

	// Load from disk cache
	m3u8Data, err := os.ReadFile(m3u8Path)
	if err != nil {
		return nil
	}

	// Only accept complete transcodings (must have #EXT-X-ENDLIST)
	if !strings.Contains(string(m3u8Data), "#EXT-X-ENDLIST") {
		log.Printf("[cache] incomplete cache (no ENDLIST), will re-transcode %s", inputFile)
		return nil
	}

	task := &Task{
		ID:          key,
		InputFile:   inputFile,
		State:       StateCompleted,
		CreatedAt:   time.Now(),
		cacheKey:    key,
		hlSDir:      taskDir,
		m3u8Content: string(m3u8Data),
		segments:    make(map[int][]byte),
	}

	m.mu.Lock()
	m.byCacheKey[key] = task
	m.tasks[key] = task
	m.mu.Unlock()

	log.Printf("[cache] Loaded cached task for %s", inputFile)
	return task
}

// @brief 执行视频实时转码任务
func (m *Manager) runTranscode(task *Task) {
	ctx, cancel := context.WithCancel(context.Background())
	task.mu.Lock()
	task.cancel = cancel
	task.State = StateRunning
	task.StartTime = time.Now()
	task.mu.Unlock()
	defer cancel()

	// Ensure task directory exists
	os.MkdirAll(task.hlSDir, 0755)

	// 使用ffprobe查看是否是HDR视频
	isHDR := m.probeIsHDR(task.InputFile)
	task.mu.Lock()
	task.IsHDR = isHDR
	task.mu.Unlock()
	log.Printf("[task:%s] hdr=%v key=%s workers=%d/%d", task.ID, isHDR, task.cacheKey,
		len(m.slotCh), m.config.MaxWorkers)

	m3u8Path := filepath.Join(task.hlSDir, "stream.m3u8")

	args := m.buildHLSArgs(task, isHDR, m3u8Path)
	cmd := exec.CommandContext(ctx, m.config.FFmpegBin, args...)
	// 不写stderr, stdout, 防止ffmpeg输出信息导致卡顿
	// @TODO: 之后改用log异步日志，避免卡顿
	cmd.Stderr = nil
	cmd.Stdout = nil

	task.mu.Lock()
	task.cmd = cmd
	task.mu.Unlock()

	err := cmd.Run()

	task.mu.Lock()
	defer task.mu.Unlock()
	if ctx.Err() == context.Canceled {
		task.State = StateCancelled
	} else if err != nil {
		task.State = StateFailed
		task.Error = err.Error()
		log.Printf("[task:%s] failed: %v", task.ID, err)
	} else {
		task.State = StateCompleted
	}

	// Load m3u8 from disk
	if m3u8Data, err := os.ReadFile(m3u8Path); err == nil {
		task.m3u8Mu.Lock()
		task.m3u8Content = string(m3u8Data)
		task.m3u8Mu.Unlock()
	}

	log.Printf("[task:%s] done: %s (%.1fs)", task.ID, task.State, time.Since(task.StartTime).Seconds())
}

func (m *Manager) buildHLSArgs(task *Task, isHDR bool, m3u8Path string) []string {
	a := []string{}
	a = append(a, "-i", task.InputFile)

	var vf string
	if isHDR {
		vf = "scale=w=min(iw\\,854):h=-2,fps=24," +
			"zscale=t=linear:npl=100,tonemap=tonemap=hable:desat=0," +
			"zscale=t=bt709:p=bt709:m=bt709:r=tv,format=yuv420p"
	} else {
		vf = "scale=w=min(iw\\,854):h=-2,format=yuv420p"
	}
	a = append(a, "-vf", vf)

	gop := 24 * m.config.SegmentTime
	a = append(a,
		"-c:v", "h264_nvenc", // 使用GPU加速转码为SDR视频
		"-preset", "p1",
		"-tune", "ll",
		"-rc", "vbr",
		"-cq", "26",
		"-b:v", "0",
		"-profile:v", "high",
		"-g", fmt.Sprintf("%d", gop),
		"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%d)", m.config.SegmentTime),
		"-spatial_aq", "1",
		"-temporal_aq", "1",
		"-pix_fmt", "yuv420p",
		"-c:a", "aac",
		"-b:a", "128k",
	)

	segPat := filepath.Join(task.hlSDir, "seg_%04d.ts")
	a = append(a,
		"-f", "hls",
		"-hls_time", fmt.Sprintf("%d", m.config.SegmentTime),
		"-hls_list_size", "0",
		"-hls_segment_filename", segPat,
		"-hls_flags", "independent_segments+append_list",
		m3u8Path,
		"-y",
	)
	return a
}

func (m *Manager) probeIsHDR(path string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, m.config.FFprobeBin, "-v", "quiet", "-print_format", "json",
		"-show_streams", "-select_streams", "v:0", path)
	out, err := cmd.Output()
	if err != nil {
		return false
	}
	var r struct {
		Streams []struct {
			ColorTransfer  string `json:"color_transfer"`
			ColorPrimaries string `json:"color_primaries"`
		} `json:"streams"`
	}
	if json.Unmarshal(out, &r) != nil || len(r.Streams) == 0 {
		return false
	}
	s := r.Streams[0]
	return s.ColorPrimaries == "bt2020" &&
		(s.ColorTransfer == "smpte2084" || s.ColorTransfer == "arib-std-b67")
}

func isHTTPURL(s string) bool {
	return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
}
