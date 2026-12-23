"""Write made-up CSV files in the same layout as the real ones:  python make_sample.py --rows 20000"""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

HEADER = ["test_id", "vehicle_id", "test_date", "test_class_id", "test_type", "test_result", "test_mileage",
          "postcode_area", "make", "model", "colour", "fuel_type", "cylinder_capacity", "first_use_date"]
CARS = [("FORD", "FOCUS"), ("FORD", "FIESTA"), ("KIA", "RIO"), ("BMW", "3 SERIES"), ("VOLKSWAGEN", "GOLF"),
        ("PEUGEOT", "207"), ("FERRARI", "458 ITALIA"), ("FERRARI", "458 SPIDER")]


def write(folder, files=4, rows=5000, seed=1):
    rng = random.Random(seed)
    Path(folder).mkdir(parents=True, exist_ok=True)
    for number in range(files):
        with open(Path(folder) / f"sample_{number + 1}.csv", "w", newline="", encoding="utf-8") as file:
            out = csv.writer(file, escapechar="\\", doublequote=False)
            out.writerow(HEADER)
            for row in range(rows):
                vehicle = rng.randrange(1, files * rows)
                car = random.Random(vehicle)  # the same vehicle always has the same details
                make, model = car.choice(CARS)
                age = car.randint(1, 20)
                colour, fuel = car.choice(["BLUE", "RED", "SILVER, TWO TONE"]), car.choice(["PE", "DI"])
                result = "F" if rng.random() > 0.97 - 0.02 * age else "P" if rng.random() < 0.9 else "PRS"
                out.writerow([row * files + number + 1, vehicle,
                              date(2021, 1, 1) + timedelta(days=rng.randrange(365)), 4,
                              "RT" if rng.random() < 0.1 else "NT", result,
                              max(0, round(rng.gauss(8000 * age, 6000))) if rng.random() > 0.01 else "", "XX",
                              make, model, colour, fuel, car.choice([998, 1248, 1560, 1995]),
                              date(2021 - age, car.randint(1, 12), 15)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Write made-up MOT files for trying the program.")
    parser.add_argument("--data", default="data")
    parser.add_argument("--files", type=int, default=4)
    parser.add_argument("--rows", type=int, default=5000, help="rows in each file")
    args = parser.parse_args()
    write(args.data, args.files, args.rows)
