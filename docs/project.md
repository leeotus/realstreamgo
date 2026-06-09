## 方案一引入前 — 原始架构图

### 系统架构图

```mermaid
graph TB
    subgraph Client["客户端 (浏览器/播放器)"]
        Player[HLS Player]
    end

    subgraph Server["streamgo 服务 (:8080)"]
        GIN[Gin Router]
        Handler[Handler 层]
        Manager[Transcoder Manager]
        WorkerPool["Worker Pool<br/>(slot channel, max=10)"]
    end

    subgraph Storage["存储层"]
        Input["输入源<br/>(本地文件 / MinIO URL)"]
        DiskCache["磁盘缓存<br/>hls_output/{cacheKey}/"]
    end

    subgraph External["外部工具"]
        FFmpeg[ffmpeg]
        FFprobe[ffprobe]
    end

    Player -->|"POST /api/transcode"| GIN
    Player -->|"GET /hls/:taskId/stream.m3u8"| GIN
    Player -->|"GET /hls/:taskId/seg_XXXX.ts"| GIN
    GIN --> Handler
    Handler --> Manager
    Manager --> WorkerPool
    WorkerPool -->|"exec.Command"| FFmpeg
    Manager -->|"probe HDR"| FFprobe
    FFmpeg -->|"写入 .ts + .m3u8"| DiskCache
    Handler -->|"读取分片"| DiskCache
    FFmpeg -->|"读取"| Input
```

### 转码任务流程图

```mermaid
flowchart TD
    A[客户端发起 POST /api/transcode] --> B{cacheKey 是否已存在?}
    B -->|"是: 内存中有任务"| C[直接返回已有 task]
    B -->|"否"| D{磁盘缓存是否完整?}
    D -->|"是: 有 #EXT-X-ENDLIST"| E[从磁盘加载,返回 task]
    D -->|"否"| F[创建新 Task, 状态=queued]

    F --> G["启动 goroutine<br/>等待 worker slot"]
    G -->|"slotCh <- struct{}{}"| H["获得 slot, 开始转码"]

    H --> I["ffprobe 探测 HDR"]
    I --> J["构建 ffmpeg 参数<br/>(整个视频一次性转码)"]
    J --> K["exec cmd.Run()<br/>阻塞等待 ffmpeg 完成"]

    K --> L{ffmpeg 退出码?}
    L -->|"成功"| M["State = Completed<br/>读取 stream.m3u8 到内存"]
    L -->|"失败"| N["State = Failed<br/>记录错误"]
    L -->|"被取消"| O["State = Cancelled"]

    M --> P["释放 worker slot<br/><-slotCh"]
    N --> P
    O --> P

    style K fill:#ff9999,stroke:#cc0000
    style K color:#000
```

### HLS 播放流程图

```mermaid
sequenceDiagram
    participant C as 客户端播放器
    participant H as Handler
    participant T as Task
    participant D as 磁盘 (hls_output/)

    Note over C,D: 1. 客户端请求转码
    C->>H: POST /api/transcode {input_file}
    H->>H: StartTask → 创建 Task, 启动 ffmpeg
    H-->>C: {task_id, hls_url, state: "queued"}

    Note over C,D: 2. 客户端轮询 m3u8 (等待转码完成)
    loop 转码未完成时
        C->>H: GET /hls/{taskId}/stream.m3u8
        H->>T: GetM3U8()
        alt m3u8 内容为空 (ffmpeg 还在转)
            T-->>H: ""
            H->>D: 尝试读磁盘 stream.m3u8
            D-->>H: 文件不存在 / 不完整
            H-->>C: 503 {error: "not ready"}
        else m3u8 已就绪
            T-->>H: m3u8 内容
            H-->>C: 200 m3u8 内容
        end
    end

    Note over C,D: 3. 获得 m3u8 后请求分片
    C->>H: GET /hls/{taskId}/seg_0000.ts
    H->>T: GetSegment(0)
    T->>T: 查内存缓存 (miss)
    T->>D: 读 seg_0000.ts
    D-->>T: 文件内容
    T->>T: 存入内存缓存
    T-->>H: []byte
    H-->>C: 200 video/mp2t

    C->>H: GET /hls/{taskId}/seg_0001.ts
    H->>T: GetSegment(1)
    T->>T: 查内存缓存 (miss)
    T->>D: 读 seg_0001.ts
    D-->>T: 文件内容
    T-->>C: 200 video/mp2t
```

### 数据模型

```mermaid
classDiagram
    class Manager {
        -config *Config
        -tasks map[string]*Task
        -byCacheKey map[string]*Task
        -slotCh chan struct{}
        +NewManager(cfg) *Manager
        +StartTask(inputFile, seekTo) (*Task, error)
        +GetTask(taskID) (*Task, bool)
        +StopTask(taskID) error
        +StopAll()
        -runTranscode(task)
        -buildHLSArgs(task, isHDR, m3u8Path) []string
        -probeIsHDR(path) bool
        -loadFromDiskCache(key, inputFile) *Task
    }

    class Task {
        +ID string
        +InputFile string
        +State TaskState
        +Error string
        +IsHDR bool
        -cmd *exec.Cmd
        -cancel context.CancelFunc
        -cacheKey string
        -hlSDir string
        -m3u8Content string
        -segments map[int][]byte
        +GetM3U8() string
        +GetSegment(seqNum) ([]byte, bool)
        +HLSDir() string
    }

    class Config {
        +CacheDir string
        +SegmentTime int
        +FFmpegBin string
        +FFprobeBin string
        +MaxWorkers int
    }

    class Handler {
        -mgr *Manager
        +StartTranscode(c)
        +GetTaskStatus(c)
        +StopTask(c)
        +ServeHLS(c)
    }

    Manager "1" --> "*" Task : manages
    Manager --> Config : uses
    Handler --> Manager : calls
```

---

### 原始架构的瓶颈

```mermaid
graph LR
    subgraph Problem["瓶颈所在"]
        A["整个视频一次性转码<br/>⏱ 200s+"] -->|"用户必须等"| B["首帧延迟 = 全部转码时间"]
        C["ffmpeg 独占 worker slot"] -->|"10路并发"| D["第11个用户排队"]
        E["无优先级"] -->|"FIFO"| F["紧急请求和预加载同等对待"]
    end

    style A fill:#ffcccc
    style B fill:#ffcccc
    style C fill:#ffffcc
    style E fill:#ffffcc
```

这就是引入方案一之前的完整架构。核心问题：**一个 ffmpeg 进程转完整个视频才能播放**，用户必须等完全部转码时间。