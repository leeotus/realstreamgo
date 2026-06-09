--StreamGo 架构采用 **Go + Gin + FFmpeg** 实时切片。引入 **Scheduler 调度器**，通过系统信号限制 GPU 占用，实现按需转码。

### 系统架构图 (System Architecture)

```mermaid
graph TB
    subgraph Client["客户端 (浏览器 / 播放器)"]
        Player[HLS Player]
    end

    subgraph Server["streamgo 服务 (:8080)"]
        GIN[Gin Router]
        Handler[Handler 层]
        Manager[Transcoder Manager]
        Scheduler[Scheduler 调度器]
        Task[Task 任务状态/内存缓存]
    end

    subgraph Storage["存储层"]
        Input["输入源 (本地文件 / MinIO)"]
        DiskCache["磁盘缓存 hls_output/{cacheKey}/"]
    end

    subgraph External["外部执行程序"]
        FFmpeg[ffmpeg 进程]
        FFprobe[ffprobe 进程]
    end

    Player -->|"1. POST /api/transcode"| GIN
    Player -->|"4. GET /hls/:taskId/stream.m3u8"| GIN
    Player -->|"5. GET /hls/:taskId/seg_*.ts"| GIN
    
    GIN --> Handler
    Handler -->|"StartTask / ServeHLS"| Manager
    
    Manager -->|"探测 HDR"| FFprobe
    Manager -->|"异步启动进程"| FFmpeg
    Manager -->|"创建/管理状态"| Task

    Scheduler -->|"1. 监测播放位置 (500ms Ticker)"| Task
    Scheduler -->|"2. 动态调节 (SIGSTOP / SIGCONT)"| FFmpeg

    FFmpeg -->|"读取视频流"| Input
    FFmpeg -->|"生成分片与 M3U8"| DiskCache

    Handler -->|"优先读内存缓存, 缺省读磁盘"| DiskCache
```

---

### 任务调度与状态转化 (Task & Scheduler Flow)

```mermaid
stateDiagram-v2
    [*] --> Queued : StartTask()<br/>进入 Worker 队列 (MaxWorkers)
    Queued --> Running : 获取 Slot 开始转码
    
    state Running {
        [*] --> FFmpeg_Running : cmd.Run()
        
        FFmpeg_Running --> FFmpeg_Paused : 缓冲超限 (Buffer >= BufferGoal)<br/>发送 SIGSTOP
        FFmpeg_Paused --> FFmpeg_Running : 缓冲不足 (Buffer < 2) / 有空闲 Slot<br/>发送 SIGCONT
    }

    Running --> Completed : 正常转码完成
    Running --> Failed : 转码失败 (错误记录)
    Running --> Cancelled : StopTask() 主动终止

    Completed --> [*]
    Failed --> [*]
    Cancelled --> [*]
```

---

### 架构核心机制 (Core Mechanisms)

1. **资源配额控制**:
   * `MaxWorkers` 协程池限制队列任务上限。
   * `MaxActive` 控制活动 FFmpeg 数量。
2. **主动流控 (Backpressure)**:
   * Client 每请求一次 `.ts` 分片，触发 `OnSegmentRequested` 上报快照位置 `clientPos`。
   * Scheduler 发现超出 `BufferGoal`，直接 `SIGSTOP` 挂起进程。
   * 客户端水位下降，发送 `SIGCONT` 恢复。