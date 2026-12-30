.PHONY: build test validate infra-up infra-down demo serve run docker-up docker-run docker-down clean
COMPOSE = docker compose --env-file deploy/.env -f deploy/docker-compose.yml

build:            ## Biên dịch vào bin/
	go build -o bin/ ./cmd/...
test:             ## Unit test của framework, không cần hạ tầng
	go vet ./... && go test -race ./...
validate: build   ## Kiểm tra cú pháp kịch bản
	./bin/soat validate

infra-up:         ## PostgreSQL + Redis + Redis Cluster trên máy, không cần Docker
	./scripts/local-infra.sh up
infra-down:
	./scripts/local-infra.sh down
demo: build       ## Hệ thống mẫu, kèm Kafka nhúng (giữ cửa sổ này mở)
	./bin/shopdemo
serve: build      ## Dashboard tại http://127.0.0.1:7788
	./bin/soat serve
run: build        ## Chạy toàn bộ kịch bản
	./bin/soat run

deploy/.env:
	@umask 077; echo "SOAT_TOKEN=$$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')" > $@
docker-up: deploy/.env ## Dựng mọi thứ bằng Docker, Kafka thật
	$(COMPOSE) up -d --build
	@echo "Dashboard: http://127.0.0.1:7788  mã truy cập: $$(cut -d= -f2 deploy/.env)"
docker-run: deploy/.env ## Chạy toàn bộ kịch bản trong Docker
	$(COMPOSE) exec soat soat run
docker-down: deploy/.env
	$(COMPOSE) down -v
clean:
	rm -rf bin reports
