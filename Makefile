GO ?= go
OUT ?= out

.PHONY: fmt vet lint test check sim charts e2e

fmt:
	@unformatted="$$(gofmt -s -l .)"; if [ -n "$$unformatted" ]; then echo "gofmt -s needed:"; echo "$$unformatted"; exit 1; fi

vet:
	$(GO) vet ./...

lint:
	$(GO) tool staticcheck ./...

test:
	$(GO) test -race ./...

check: fmt vet lint test

sim:
	@mkdir -p $(OUT)
	$(GO) run ./cmd/kqsim gen -config testdata/gen-default.json > $(OUT)/trace.csv
	$(GO) run ./cmd/kqsim compare -trace $(OUT)/trace.csv testdata/policies/fifo.json testdata/policies/quota.json testdata/policies/borrow.json testdata/policies/drf.json testdata/policies/reactive.json testdata/policies/predictive.json

charts:
	@mkdir -p $(OUT)
	$(GO) run ./cmd/kqsim gen -config testdata/gen-default.json > $(OUT)/trace.csv
	$(GO) run ./cmd/kqsim charts -trace $(OUT)/trace.csv -out docs testdata/policies/fifo.json testdata/policies/quota.json testdata/policies/borrow.json testdata/policies/drf.json testdata/policies/reactive.json testdata/policies/predictive.json

e2e:
	./hack/e2e.sh
