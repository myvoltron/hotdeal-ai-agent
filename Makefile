.PHONY: export-layer stage sam-build

export-layer:
	uv export --frozen --no-hashes --no-default-groups --no-emit-project -o deploy/aws/layer/requirements.txt

stage: export-layer
	rm -rf deploy/aws/src
	mkdir -p deploy/aws/src
	cp -R backend shared deploy/aws/src/
	find deploy/aws/src -type d -name "__pycache__" -exec rm -rf {} +

sam-build: stage
	sam build --use-container
