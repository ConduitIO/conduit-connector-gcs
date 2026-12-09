VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio/conduit-connector-gcs.version=${VERSION}'" -o conduit-connector-gcs cmd/connector/main.go

# The emulator tests (destination, test/chaos) need fake-gcs-server:
#   docker run -d -p 4443:4443 fsouza/fake-gcs-server:1.52.2 -backend memory -scheme http -port 4443 \
#     -public-host localhost:4443 -external-url http://localhost:4443
#   export OBJECTSTORE_GCS_ENDPOINT=http://localhost:4443/storage/v1/
# The memory backend is needed: the default filesystem backend has no versioning.
.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

.PHONY: lint
lint:
	golangci-lint run

.PHONY: generate
generate:
	go generate ./...

.PHONY: guardmut
guardmut:
	$(GUARDMUT) -root . -dirs destination -baseline .github/guardmut-baseline.txt \
		-guards .github/guardmut-guards.txt -parallel 2 -timeout 10m
