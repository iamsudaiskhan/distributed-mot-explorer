# Distributed MOT explorer

[![tests](https://github.com/iamsudaiskhan/distributed-mot-explorer/actions/workflows/tests.yml/badge.svg)](https://github.com/iamsudaiskhan/distributed-mot-explorer/actions/workflows/tests.yml)

Searches **42 million real UK vehicle tests** by splitting them between several processes, on one computer or more. Each process keeps its own part of the data and answers for it, and the answers are combined. Built with Python, MPI and SQLite.

An MOT is the yearly safety test for vehicles in the UK.

![Pass rate of the Kia Rio by age, falling from 94% at 3 years to 59% at 21 years](docs/kia_rio.png)

*From this program, on every UK test in 2023. Ages with fewer than 100 tests are left out.*

## Try it

You need Python 3.10 or newer and MPI (`sudo apt install openmpi-bin libopenmpi-dev`, `brew install open-mpi`, or Microsoft MPI on Windows).

```bash
pip install -r requirements.txt
python make_sample.py
mpiexec -n 2 python import_data.py
mpiexec -n 2 python explorer.py passrate --make KIA --model RIO --by age
mpiexec -n 2 python explorer.py search --make FORD --model FOCUS --year 2014
mpiexec -n 2 python explorer.py
```

`make_sample.py` writes 20,000 made-up tests. The last command opens a window with the same searches and charts.

For the real data, download the [anonymised MOT results](https://www.data.gov.uk/dataset/c63fca52-ae4c-4b75-bab5-8b4735e1a4c9/anonymised-mot-tests-and-results) and put the unzipped test result file in `data/`. I used the 2023 results: a 1.2 GB download that unpacks to 3.7 GB and needs about 6 GB more for the databases. The Driver and Vehicle Standards Agency publishes them under the Open Government Licence.

### On two computers

Put this folder, with the same `data/` files, in the same place on both computers, then list both when you start it. With Microsoft MPI:

```bash
mpiexec -hosts 2 LAPTOP-A 1 LAPTOP-B 1 python import_data.py
mpiexec -hosts 2 LAPTOP-A 1 LAPTOP-B 1 python explorer.py
```

Each laptop loads and keeps only its own half. The first version was run this way, but I have not run this one on two computers.

## How it works

```mermaid
flowchart LR
    U[Your question] --> P0[Process 0]
    P0 -- broadcast --> A[Process 0: own shard]
    P0 -- broadcast --> B[Process 1: own shard]
    A -- gather --> M[Process 0: combine]
    B -- gather --> M
    M --> R[Answer]
```

- **Loading.** A whole year of data is one 3.7 GB file, so it is cut into 100 MB pieces. Pieces are shared out before work starts, and every process loads its own into its own SQLite database, called a shard.
- **Cutting.** A cut can land in the middle of a line. Each process loads only the lines that begin inside its piece, so no line is lost or read twice.
- **Sorting once.** Rows are first added in the order they are read, then sorted into the real tables at the end. Inserting them straight into sorted tables slowed to a crawl after about 15 million rows per process.
- **Searching.** Every process counts its matches and sends back only its first few rows. That is enough to work out the first few overall.
- **Pass rates.** Each process sends passes and totals, not percentages. Averaging percentages from parts of different sizes would give a wrong answer.
- **Errors.** If one process fails, its error travels back with the answers. Otherwise the others would wait for ever.

## Speed

Loading all 42,216,721 tests from 2023 on a 2-core cloud machine, one run each. Every row was accepted.

| Processes | Time |
|---|---|
| 1 | 11 min 29 s |
| 2 | 6 min 50 s |

Questions over the loaded data, with 2 processes:

| Question | Tests that match | Time |
|---|---|---|
| Kia Rio pass rate by age | 98,205 | 0.4 to 0.7 s |
| Ford Focus first used in 2014 | 93,848 | 1.1 s |
| Volkswagens with 100,000 miles or more | 1,302,558 | 3.8 s |

I counted all three again with a separate `awk` script that reads the original file, and every number was the same.

## Tests

```bash
python -m pytest
```

The tests start real MPI processes and check that 1, 2 and 3 processes give the same answer. Another cuts a file at every possible size and checks that each row is loaded exactly once. They also break one shard on purpose to check that the error reaches the user.

## Limits

- Searching needs the same number of processes as loading did.
- If a vehicle's details change between tests, each shard keeps the first version it reads.
- This version has run on one computer. The first version also ran on two laptops at once.

## Background

The first version was a group project for Parallel and Distributed Computing at Forman Christian College, by Muhammad A Saleem, Hamyal Hassan and Sudais Khan. It loaded 12 million tests from 2021. This is my later version, with a command line, tests and a loader that handles a full year.
