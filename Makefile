.PHONY: stage sam-build

stage:
	rm -rf deploy/aws/src
	mkdir -p deploy/aws/src
	cp -R backend shared deploy/aws/src/
	find deploy/aws/src -type d -name "__pycache__" -exec rm -rf {} +

sam-build: stage
	sam build --use-container
