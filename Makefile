.PHONY: build release run client test docker clean fmt

build:
	cargo build --locked

release:
	cargo build --locked --release

run: release
	./target/release/scribe-rs --config config/scribe.yaml

client:
	cargo run --bin scribe-client -- --category test --message "hello from make"

test:
	cargo test --locked --all-targets

docker:
	docker build -t scribe-rs:latest .

docker-up:
	docker compose -f deploy/docker-compose.yml up -d --build

docker-down:
	docker compose -f deploy/docker-compose.yml down

fmt:
	cargo fmt

clean:
	cargo clean
	rm -rf data/
