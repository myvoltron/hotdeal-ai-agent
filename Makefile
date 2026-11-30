.PHONY: export-layer export-collector-layer stage sam-build

export-layer:
	mkdir -p deploy/aws/layer
	uv export --frozen --no-hashes --no-default-groups --no-emit-project -o deploy/aws/layer/requirements.txt

export-collector-layer:
	mkdir -p deploy/aws/collector-layer
	uv export --frozen --no-hashes --only-group collector --no-emit-project -o deploy/aws/collector-layer/requirements.txt

stage: export-layer export-collector-layer
	rm -rf deploy/aws/src
	mkdir -p deploy/aws/src
	cp -R backend collector shared deploy/aws/src/
	find deploy/aws/src -type d -name "__pycache__" -exec rm -rf {} +

sam-build: stage
	sam build --use-container
