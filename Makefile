.PHONY: build pack docs-config
build:
	mkdir -p bin
	go build -trimpath -o bin/automove-worker ./cmd/automove-worker

pack:
	bash scripts/pack.sh dist

docs-config:
	python3 scripts/gen-readme-config.py .
