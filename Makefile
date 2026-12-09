.PHONY: test vet build persist-test sdk-test verify

test:
	go test -race -count=1 ./...
vet:
	go vet ./...
# Developer/demo compile checks; deployment uses deploy/v3/build-live.py.
build:
	go build -o bin/hub-demo ./cmd/hub-demo
	go build -o bin/longbridge-hub-v3-dev ./live
persist-test:
	go test -race -count=1 ./persist/... && go vet ./persist/...
sdk-test:
	go test -race -count=1 ./live/... && go vet ./live/... && go build -o /dev/null ./live
verify:
	bash scripts/verify.sh
