package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"
	"github.com/lijianxian/streamgo/handler"
	"github.com/lijianxian/streamgo/transcoder"
)

func main() {
	cfg := &transcoder.Config{
		CacheDir:    getEnv("CACHE_DIR", "./hls_output"),
		SegmentTime: 3,
		FFmpegBin:   getEnv("FFMPEG_BIN", "ffmpeg"),
		FFprobeBin:  getEnv("FFPROBE_BIN", "ffprobe"),
		MaxWorkers:  10,         // max queued tasks
		MaxActive:   3,          // max simultaneously running ffmpeg processes
		BufferGoal:  5,          // pause task after 5 segments ahead of client
	}

	mgr := transcoder.NewManager(cfg)
	r := gin.Default()
	h := handler.New(mgr)

	api := r.Group("/api")
	{
		api.POST("/transcode", h.StartTranscode)
		api.GET("/task/:taskId", h.GetTaskStatus)
		api.DELETE("/task/:taskId", h.StopTask)
	}

	r.GET("/hls/:taskId/*filepath", h.ServeHLS)
	r.StaticFile("/", "./static/index.html")

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		mgr.StopAll()
		os.Exit(0)
	}()

	port := getEnv("PORT", "8080")
	log.Printf("Stream server on :%s (memory-only HLS)", port)
	if err := r.Run(":" + port); err != nil {
		log.Fatalf("Failed: %v", err)
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
