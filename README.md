# supabase-realtime-go

Supabase Realtime SDK for Go.
Implements Phoenix Channels over WebSocket and supports `postgres_changes`.

Version: `v1.0.0`

## Install

```bash
go get github.com/ptokihery/supabase-realtime-go
```

## Quickstart

Create a `.env` file in the project root (same level as `go.mod`):

```env
SUPABASE_URL=https://<project>.supabase.co
SUPABASE_ANON_KEY=your_anon_key
# Optional, defaults to SUPABASE_ANON_KEY
SUPABASE_JWT=your_jwt
```

Example:

```go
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
		log.Fatal("set SUPABASE_URL and SUPABASE_ANON_KEY")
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

	ch := client.Channel("public:screenshots")
	ch.OnInsert(func(row map[string]any) {
		fmt.Println("INSERT:", row)
	})
	ch.OnSubscribe(func(status string, response map[string]any) {
		log.Printf("SUBSCRIBE status=%s response=%v", status, response)
	})

	ch.Subscribe("public", "screenshots")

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
```

## Notes

- Realtime emits changes only for tables enabled in replication.
  Enable it in the Supabase dashboard or via SQL:

```sql
alter publication supabase_realtime add table public.screenshots;
```

## API

- `realtime.NewClient(Config)`
- `Client.Connect()` / `Client.Close()`
- `Client.Channel(topic)`
- `Channel.Subscribe(schema, table)`
- `Channel.OnInsert/OnUpdate/OnDelete`
- `Channel.OnSubscribe` (join feedback)
- `Channel.OnPostgresChanges` (raw payload)

## Docs

See `docs/realtime.md`.

## Testing

```bash
go test ./...
```

## Linting

```bash
golangci-lint run
```

## Maintainer

Tokihery RANDRIANAMBININTSOA — tokihery15@gmail.com

## License

MIT