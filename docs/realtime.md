# Realtime Usage

This package provides a minimal Realtime client compatible with Supabase Phoenix channels.

## Client

```go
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
```

## Channel

```go
ch := client.Channel("public:screenshots")

ch.OnInsert(func(row map[string]any) {
	fmt.Println("INSERT", row)
})

ch.OnSubscribe(func(status string, response map[string]any) {
	log.Printf("SUBSCRIBE status=%s response=%v", status, response)
})

ch.Subscribe("public", "screenshots")
```

## Notes

- Changes are delivered only for tables enabled in replication.
- Provide `JWT` if you rely on Row Level Security policies.
- Enable `LogMessages` to see inbound events for debugging.