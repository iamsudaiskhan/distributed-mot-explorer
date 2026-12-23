# Distributed MOT explorer

[![tests](https://github.com/iamsudaiskhan/distributed-mot-explorer/actions/workflows/tests.yml/badge.svg)](https://github.com/iamsudaiskhan/distributed-mot-explorer/actions/workflows/tests.yml)

Searches millions of UK vehicle tests by splitting them between several processes, on one computer or more. Each process keeps its own part of the data and answers for it, and the answers are combined. Built with Python, MPI and SQLite.

An MOT is the yearly safety test for vehicles in the UK. The first version loaded **12 million real tests** and ran on two laptops at once.

![Pass rate of the Kia Rio by age, falling from about 100% to about 55% at 20 years](docs/kia_rio.png)

*Drawn by the first version from the real 2021 data.*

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

For the real data, download the [anonymised MOT results](https://www.data.gov.uk/dataset/c63fca52-ae4c-4b75-bab5-8b4735e1a4c9/anonymised-mot-tests-and-results) and put the CSV files in `data/`. The Driver and Vehicle Standards Agency publishes them under the Open Government Licence.

### On two computers

Put this folder, with the same `data/` files, in the same place on both computers, then list both when you start it. With Microsoft MPI:

```bash
mpiexec -hosts 2 LAPTOP-A 1 LAPTOP-B 1 python import_data.py
mpiexec -hosts 2 LAPTOP-A 1 LAPTOP-B 1 python explorer.py
```

Each laptop loads and keeps only its own half. The first version was run this way.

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

- **Loading.** Files are shared out before work starts, biggest first, each to the process with the least so far. Every process then loads its own files into its own SQLite database, called a shard, without waiting for the others.
- **Searching.** Every process counts its matches and sends back only its first few rows. That is enough to work out the first few overall.
- **Pass rates.** Each process sends passes and totals, not percentages. Averaging percentages from parts of different sizes would give a wrong answer.
- **Errors.** If one process fails, its error travels back with the answers. Otherwise the others would wait for ever.

## Speed

Loading 2 million made-up tests on a 2-core cloud machine, one run each:

| Processes | Time |
|---|---|
| 1 | 23.8 s |
| 2 | 13.1 s |

The first version loaded the 12 million real tests in about 10 minutes with two processes on one laptop. On two laptops it took 12.5 minutes, because the work was split in half and everyone waits for the slower machine.

## Tests

```bash
python -m pytest
```

The tests start real MPI processes and check that 1, 2 and 3 processes give the same answer. They also break one shard on purpose to check that the error reaches the user.

## Limits

- Searching needs the same number of processes as loading did.
- If a vehicle's details change between files, each shard keeps the first version it reads.
- I have run this version on made-up data only. The 12 million real tests were loaded with the first version.

## Background

The first version was a group project for Parallel and Distributed Computing at Forman Christian College, by Muhammad A Saleem, Hamyal Hassan and Sudais Khan. This is my later version, with a command line, sample data and tests.
