package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/joho/godotenv"
	"github.com/ptokihery/supabase-realtime-go/realtime"
)

func main() {
	if err := loadEnvFromRoot(); err != nil {
		log.Fatal(err)
	}

	url := os.Getenv("SUPABASE_URL")
	apiKey := os.Getenv("SUPABASE_ANON_KEY")
	jwt := os.Getenv("SUPABASE_JWT")
	if jwt == "" {
		jwt = apiKey
	}

	if url == "" || apiKey == "" {
		log.Fatal("set SUPABASE_URL and SUPABASE_ANON_KEY (use a .env file or environment variables)")
	}

	client := realtime.NewClient(realtime.Config{
		URL:         url,
		ApiKey:      apiKey,
		JWT:         jwt,
		Logf:        log.Printf,
		LogMessages: false,
	})

	if err := client.Connect(); err != nil {
		log.Fatalf("connect realtime: %v", err)
	}
	defer client.Close()

	ch := client.Channel("public:capture_violation_queue")
	ch.OnInsert(func(row map[string]any) {
		fmt.Println("INSERT:", row)
	})
	ch.OnSubscribe(func(status string, response map[string]any) {
		log.Printf("SUBSCRIBE status=%s response=%v", status, response)
	})

	ch.Subscribe("public", "capture_violation_queue")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	<-ctx.Done()
}

func loadEnvFromRoot() error {
	root := findProjectRoot()
	if root == "" {
		return fmt.Errorf("could not find go.mod to locate .env")
	}
	envPath := filepath.Join(root, ".env")
	if err := godotenv.Load(envPath); err == nil {
		return nil
	}

	b, err := os.ReadFile(envPath)
	if err != nil {
		return fmt.Errorf("failed to read %s: %w", envPath, err)
	}
	cleaned := strings.TrimPrefix(string(b), "\ufeff")
	m, err := godotenv.Unmarshal(cleaned)
	if err != nil {
		return fmt.Errorf("failed to parse %s: %w", envPath, err)
	}
	for k, v := range m {
		if os.Getenv(k) == "" {
			_ = os.Setenv(k, v)
		}
	}
	return nil
}

func findProjectRoot() string {
	dir, err := os.Getwd()
	if err != nil {
		return ""
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}
