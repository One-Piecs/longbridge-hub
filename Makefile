.PHONY: test vet build persist-test sdk-test

test:
	go test -race -count=1 ./...
vet:
	go vet ./...
build:
	go build -o bin/hub-demo ./cmd/hub-demo
persist-test:
	cd persist && go mod tidy && go test -race -count=1 ./... && go vet ./...
sdk-test:
	cd live && go mod tidy && go test ./... && go vet ./... && go build .
