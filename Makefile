# check: what must be green before a commit in this fork. The systests start a Java media driver
# (systests/driver/aeron-all-1.53.3.jar), so a JDK 17 or later `java` (trading-poc: 25) must be on PATH.
.PHONY: check vet test

check: vet test

vet:
	go vet ./...

test:
	go test -race ./...
