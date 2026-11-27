Copy-Item .env.example .env -ErrorAction SilentlyContinue
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
python pipeline.py data/road_accidents.csv
pytest -q
