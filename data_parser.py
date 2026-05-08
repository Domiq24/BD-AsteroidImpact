import json
import time

import requests
import csv

if __name__ == "__main__":
    objects = requests.get("https://ssd-api.jpl.nasa.gov/sentry.api").json()
    counter = 0
    header = True

    with open('data.csv', 'a', newline='') as f:
        for obj in objects["data"]:
            if counter == 300:
                time.sleep(30)
                counter = 0

            pred_json = requests.get("https://ssd-api.jpl.nasa.gov/sentry.api?des=" + obj["des"]).json()
            pred = pred_json["summary"]
            orb_json = requests.get("https://ssd-api.jpl.nasa.gov/sbdb.api?des=" + obj["des"]).json()
            orb = orb_json["orbit"]
            elems = {}
            for el in orb["elements"]:
                elems.update({el["name"]: el["value"]})
            orb.pop("elements")
            data = {**pred, **orb, **elems}
            print(data)

            if header:
                writer = csv.DictWriter(f, fieldnames=data.keys())
                writer.writeheader()
            writer.writerow(data)
            header = False
            counter += 1