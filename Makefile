BIN     := dwget
PREFIX  ?= /usr/local

VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: all build test race vet fmt clean install uninstall

all: build

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X github.com/Rythlan/dwget/internal/dl.Version=$(VERSION)" -o $(BIN) ./cmd/dwget

test:
	go test -count=1 ./...

race:
	go test -count=1 -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

clean:
	rm -f $(BIN)

install: build
	install -d $(DESTDIR)$(PREFIX)/bin
	install -m 755 $(BIN) $(DESTDIR)$(PREFIX)/bin/$(BIN)

uninstall:
	rm -f $(DESTDIR)$(PREFIX)/bin/$(BIN)