# PySpark Shared Variables Assignment

This project demonstrates shared variables in PySpark.

The program generates 10,000 sample e-commerce transactions, uses broadcast variables for small lookup dictionaries, compares a broadcast-map approach with regular DataFrame joins, and uses accumulators to track transaction metrics.

## Project Files

- `main.py`: Generates sample data, uses broadcast variables, compares timing with joins, and prints accumulator results.
- `requirements.txt`: Lists the required Python package.
- `README.md`: Explains the assignment and how to run it.
- `output.txt`: Contains the assignment code and representative program output.

## Broadcast Variables

Broadcast variables share small reference data with worker nodes. This project broadcasts category discount rates and region tax rates.

## Accumulators

Accumulators collect simple metrics from worker tasks back to the driver. This project tracks total processed transactions, high-value transactions, Electronics transactions, and large-quantity transactions.

## Install Dependencies

```bash
pip install -r requirements.txt
```

## Run the Program

```bash
python main.py
```
