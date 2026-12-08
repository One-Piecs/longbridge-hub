module github.com/One-Piecs/longbridge-hub/v3/live

go 1.24.0

require (
	github.com/One-Piecs/longbridge-hub/v3 v3.0.0
	github.com/One-Piecs/longbridge-hub/v3/persist v0.0.0
	github.com/longbridge/openapi-go v0.31.0
	github.com/shopspring/decimal v1.3.1
)

require (
	github.com/Allenxuxu/ringbuffer v0.0.11 // indirect
	github.com/BurntSushi/toml v1.3.2 // indirect
	github.com/Netflix/go-env v0.0.0-20220526054621-78278af1949d // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/golang/protobuf v1.5.2 // indirect
	github.com/google/go-querystring v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/websocket v1.5.0 // indirect
	github.com/jinzhu/copier v0.3.5 // indirect
	github.com/joho/godotenv v1.4.0 // indirect
	github.com/longbridge/openapi-protobufs/gen/go v0.7.0 // indirect
	github.com/longbridge/openapi-protocol/go v0.5.0 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v0.1.9 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/oauth2 v0.35.0 // indirect
	golang.org/x/sys v0.22.0 // indirect
	google.golang.org/protobuf v1.28.1 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.55.3 // indirect
	modernc.org/mathutil v1.6.0 // indirect
	modernc.org/memory v1.8.0 // indirect
	modernc.org/sqlite v1.34.5 // indirect
)

replace github.com/One-Piecs/longbridge-hub/v3 => ..

replace github.com/One-Piecs/longbridge-hub/v3/persist => ../persist
