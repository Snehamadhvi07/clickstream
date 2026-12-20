PY ?= python3
DATA := data

.PHONY: test demo live serve clean

test:
	$(PY) -m pytest -q -p no:warnings

# Produce 30 minutes of traffic, process it, print the windows.
demo: clean
	$(PY) -m clickstream produce --topic $(DATA)/topic --minutes 30 --users 300
	$(PY) -m clickstream process --topic $(DATA)/topic --db $(DATA)/metrics.db
	$(PY) -m clickstream show --db $(DATA)/metrics.db

# Live: producer replays traffic at 60x (one minute per second), processor follows, dashboard on :8000.
live: clean
	$(PY) -m clickstream produce --topic $(DATA)/topic --minutes 60 --users 400 --speed 60 & \
	$(PY) -m clickstream process --topic $(DATA)/topic --db $(DATA)/metrics.db --follow & \
	sleep 1; $(PY) -m clickstream serve --db $(DATA)/metrics.db --port 8000

serve:
	$(PY) -m clickstream serve --db $(DATA)/metrics.db --port 8000

clean:
	rm -rf $(DATA)
