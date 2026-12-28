# NYC Subway Live Arrivals Pipeline

A data pipeline that collects live New York subway arrival predictions and keeps them in one accurate, up-to-date table, even when the data is messy or a program crashes.

**Built with:** Python, Redpanda, DuckDB, Docker, pytest

**Contents:** [Overview](#overview) · [How it works](#how-it-works) · [Results](#results) · [The best bug I found](#the-best-bug-i-found) · [Run it yourself](#run-it-yourself) · [Project files](#project-files) · [Limits](#limits)

---

## Overview

### The problem

The MTA provides an online list of when trains are expected to arrive at different stations, and this information is updated frequently. Sometimes previous predictions are superseded and some are obsolete. Also, two different trains may have the same identification number.

Whilst easily able to store this information, ensuring that the information is correct is more difficult. And that is what this work involves.

### Why I built this

Whilst there are many examples which show how data can be transferred between locations, I was interested in understanding how data engineers ensure that data remains up to date. To do this I created an external (and uncontrolled) data source, allowing problems to occur automatically.

---

## How it works

```mermaid
flowchart LR
  A[MTA live feed] --> B[Producer]
  B --> C[(Redpanda)]
  C --> D[Consumer]
  D --> E[(DuckDB table)]
```

| Step | Part | What it does |
|---|---|---|
| 1 | **Producer** | Downloads the feed every 15 seconds |
| 2 | **Redpanda** | Stores each prediction (as a log) – similar to Kafka  |
| 3 | **Consumer** | Consumer Reads from the logbook to update a table |
| 4 | **DuckDB** | Stores a table – one row for each train at each station, together with the most recent prediction.|

Two more tools check the work:

- **Replay** re-creates the table from the logbook and verifies that it is identical to the original.
- **Monitor** warns if the data is old, the consumer falls behind, or too much data is bad.

### When things go wrong

| Problem | What the pipeline does |
|---|---|
| The same prediction arrives twice | Keeps one copy |
| An old prediction arrives late | Ignores it and keeps the newer one |
| The data is unreadable | Sets it aside with the reason, and keeps running |
| The consumer crashes | Picks up where it left off |
| The feed stops updating | The monitor shows an alert |

---

## Results

| Measure | Result |
|---|---|
| Live predictions processed | 153,189 |
| Clean rows produced | 4,967 |
| Mixed-up trains in that run | 0 |
| Table rebuilt from the logbook | Exact match |
| Automated tests | 27 passing |

---

## The best bug I found

**What I saw:** Initially I assumed that each train has its own ‘trip’ ID. Everything worked and yet a customer identified 394 ‘duplicate’ predictions from 183,560.
**What was really happening:** 
None of these were duplicated, they all arrived at different times. For two of them the predictions were 362 seconds apart at four stations. Clearly two trains were using the same trip ID. My program recognised one and discarded the other. That points to **two different trains sharing one trip ID**. My code was keeping one and throwing the other away.

**How I fixed it:** I added the MTA's separate train ID to tell trains apart. I also included a counter to identify when (if) two trains become confused and are processed incorrectly.

**What I learned:** An automated process/pipeline can operate without errors and yet fail to record information. As well as recording information, it is important to identify and analyse information which is not recorded.

---

## Run it yourself

You need Docker and Python 3.

**1. Set up**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d
docker exec redpanda rpk topic create mta.trip_updates.v2 -p 1
```

**2. Start the pipeline.** Run each command in its own terminal, with the environment activated:

```bash
python producer.py
python consumer.py
python monitor.py --watch
```

**3. Check it.** Stop the consumer before running the replay:

```bash
python -m pytest -q
python replay.py --into rebuilt.duckdb
```

---

## Project files

| File | Purpose |
|---|---|
| `producer.py` | Downloads the feed and sends it to Redpanda |
| `consumer.py` | Reads from Redpanda and updates the table |
| `warehouse.py` | The rules for new, repeated, late and bad data |
| `schema.sql` | Defines the database tables |
| `replay.py` | Rebuilds the table and compares it |
| `monitor.py` | Checks that the pipeline is healthy |
| `fetch_once.py` | Prints one copy of the feed, for exploring |
| `check_trains.py` | Checks whether trains share a trip ID |
| `tests/` | Automated tests |

---

## Limits

- It covers the numbered subway lines and the S shuttle, not the lettered lines.
- It keeps only the latest prediction, not a history of changes.
- It runs on one computer. The goal was accuracy, not huge scale.