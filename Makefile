.PHONY: install producer producer-replay app topics clean

install:
	uv sync

producer:
	uv run python -m ingest.producer

producer-replay:
	uv run python -m ingest.producer --replay

app:
	uv run streamlit run app/main.py

topics:
	bash scripts/setup_topics.sh

clean:
	rm -rf .venv __pycache__ **/__pycache__
