package handler

import (
	"path/filepath"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/lijianxian/streamgo/transcoder"
)

type Handler struct{ mgr *transcoder.Manager }

func New(mgr *transcoder.Manager) *Handler { return &Handler{mgr: mgr} }

type startReq struct {
	InputFile string  `json:"input_file" binding:"required"`
	SeekTo    float64 `json:"seek_to"`
}

func (h *Handler) StartTranscode(c *gin.Context) {
	var req startReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}

	task, err := h.mgr.StartTask(req.InputFile, req.SeekTo)
	if err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{
		"task_id": task.ID,
		"hls_url": "/hls/" + task.ID + "/stream.m3u8",
		"state":   task.State,
	})
}

func (h *Handler) GetTaskStatus(c *gin.Context) {
	task, ok := h.mgr.GetTask(c.Param("taskId"))
	if !ok {
		c.JSON(404, gin.H{"error": "task not found"})
		return
	}
	c.JSON(200, gin.H{
		"task_id": task.ID,
		"state":   task.State,
		"is_hdr":  task.IsHDR,
		"error":   task.Error,
	})
}

func (h *Handler) StopTask(c *gin.Context) {
	if err := h.mgr.StopTask(c.Param("taskId")); err != nil {
		c.JSON(404, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"message": "stopped"})
}

func (h *Handler) ServeHLS(c *gin.Context) {
	taskID := c.Param("taskId")
	fpath := c.Param("filepath")

	cleanPath := filepath.Clean(strings.TrimPrefix(fpath, "/"))
	if strings.Contains(cleanPath, "..") {
		c.JSON(400, gin.H{"error": "invalid"})
		return
	}

	// Look up task
	// For cached tasks, taskID starts with "cached_", rest is the cache key prefix
	task, ok := h.mgr.GetTask(taskID)
	if !ok {
		c.JSON(404, gin.H{"error": "task not found"})
		return
	}

	// m3u8: read live from disk (captures in-progress transcoding state)
	if strings.HasSuffix(cleanPath, ".m3u8") {
		content := task.GetLiveM3U8()
		if content != "" {
			c.Header("Content-Type", "application/vnd.apple.mpegurl")
			c.Header("Cache-Control", "no-cache")
			c.Header("Access-Control-Allow-Origin", "*")
			c.String(200, content)
			return
		}
		c.JSON(503, gin.H{"error": "not ready", "state": task.State})
		return
	}

	// ts segment: try memory first, fallback to disk
	if strings.HasSuffix(cleanPath, ".ts") {
		base := filepath.Base(cleanPath)
		numStr := strings.TrimSuffix(strings.TrimPrefix(base, "seg_"), ".ts")
		seqNum, err := strconv.Atoi(numStr)
		if err != nil {
			c.JSON(400, gin.H{"error": "invalid segment"})
			return
		}

		// Notify scheduler: client is watching this task at this position
		h.mgr.Scheduler.OnSegmentRequested(taskID, seqNum)

		data, ok := task.GetSegment(seqNum)
		if ok {
			c.Header("Content-Type", "video/mp2t")
			c.Header("Access-Control-Allow-Origin", "*")
			c.Data(200, "video/mp2t", data)
			return
		}
		c.JSON(503, gin.H{"error": "segment not ready", "state": task.State})
		return
	}

	c.JSON(400, gin.H{"error": "unknown file type"})
}
