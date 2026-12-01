export PYTHONPATH := src

.PHONY: install data test demo tf-validate

install:
	pip install -r requirements-dev.txt

data:
	python scripts/generate_sample_data.py

test:
	python -m pytest -q

# Offline demo (no API key): onboard, approve, run both sources
demo:
	python -m adp onboard --source data/sample/trips_sample.csv --name trips --offline
	python -m adp approve --name trips
	python -m adp run --spec specs/approved/trips.json --input data/sample/trips_sample.csv --out out/trips

# With GROQ_API_KEY set (free key: console.groq.com), drop --offline to let the LLM propose the spec
agent-demo:
	python -m adp onboard --source data/sample/orders_sample.jsonl --name orders

tf-validate:
	cd terraform && terraform init -backend=false && terraform validate
