.RECIPEPREFIX = >
.PHONY: build test-unit test-int-kafka test-int-nats demo-kafka demo-nats demo-kafka-partition demo-nats-partition

build:
> cd go && go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o bin/sdtool .
> cd go && CGO_ENABLED=0 GOOS=linux go test -c -tags integration -o bin/sdtool.test .

test-unit:
> cd go && go test -v ./...

test-int-kafka:
> docker exec cliente /app/sdtool.test -test.v -sys kafka

test-int-nats:
> docker exec cliente-nats /app/sdtool.test -test.v -sys nats

demo-kafka:
> ./demo/demo.sh kafka

demo-nats:
> ./demo/demo.sh nats

demo-kafka-partition:
> ./demo/demo.sh kafka partition

demo-nats-partition:
> ./demo/demo.sh nats partition
