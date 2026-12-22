"""One-off export of every query result the app needs into ./data/*.parquet.

Run once against Snowflake:  python export_data.py --connection TIB
The app itself never connects to Snowflake.
"""
import argparse
import json
from pathlib import Path

import pandas as pd
import snowflake.connector

DATA = Path(__file__).parent / "data"

POLYGONS = {
    "Global": "POLYGON((-118.389015198 34.092757508,-73.933868408 40.864977873,-78.47448349 33.898489435,-118.389015198 34.092757508))",
    "Local": "POLYGON((-73.819815516 40.783403069,-74.161494076 40.717999437,-73.835597634 40.727238441,-73.819815516 40.783403069))",
}
POLY_RES = {"Global": range(2, 6), "Local": range(7, 11)}


def main(connection: str) -> None:
    DATA.mkdir(exist_ok=True)
    conn = snowflake.connector.connect(connection_name=connection)
    cur = conn.cursor()

    def q(sql: str) -> pd.DataFrame:
        return cur.execute(sql).fetch_pandas_all()

    # Viz 1: random world points -> H3 cells (100k rows for res 0-3, 1M rows for res 2-4)
    frames = []
    for rows, resolutions in ((100_000, range(0, 4)), (1_000_000, range(2, 5))):
        for res in resolutions:
            df = q(
                f"select distinct h3_point_to_cell_string(ST_POINT(UNIFORM(-180, 180, random()), "
                f"UNIFORM(-90, 90, random())), {res}) as h3 from table(generator(rowCount => {rows}))"
            )
            df["RES"], df["ROWS"] = res, rows
            frames.append(df)
    pd.concat(frames).to_parquet(DATA / "random_cells.parquet", index=False)

    # Viz 2: original polygons + H3_COVERAGE / H3_POLYGON_TO_CELLS
    shapes = q("select scale_of_polygon, st_asgeojson(geog)::string as geojson from snowpublic.streamlit.h3_polygon_spherical")
    shapes["COORDINATES"] = shapes["GEOJSON"].apply(lambda g: json.dumps(json.loads(g)["coordinates"][0]))
    shapes[["SCALE_OF_POLYGON", "COORDINATES"]].to_parquet(DATA / "polygon_shapes.parquet", index=False)

    frames = []
    for scale, wkt in POLYGONS.items():
        for res in POLY_RES[scale]:
            for fn, func in (("COVERAGE", "h3_coverage_strings"), ("POLYFILL", "h3_polygon_to_cells_strings")):
                df = q(f"select value::string as h3 from table(flatten({func}(to_geography('{wkt}'), {res})))")
                df["SCALE"], df["RES"], df["FN"] = scale, res, fn
                frames.append(df)
    pd.concat(frames).to_parquet(DATA / "polygon_cells.parquet", index=False)

    # Viz 3: NY taxi pickups, res 6-9
    frames = []
    for res in range(6, 10):
        df = q(f"select h3_point_to_cell_string(pickup_location, {res}) as h3, count(*) as count "
               f"from snowpublic.streamlit.h3_ny_taxi_rides group by 1")
        df["RES"] = res
        frames.append(df)
    pd.concat(frames).to_parquet(DATA / "taxi.parquet", index=False)

    # Viz 4: US cell towers, res 2-7
    frames = []
    for res in range(2, 8):
        df = q(f"select h3_latlng_to_cell_string(lat, lon, {res}) as h3, count(*) as count "
               f"from OPENCELLID.PUBLIC.RAW_CELL_TOWERS where mcc between 310 and 316 group by 1")
        df["RES"] = res
        frames.append(df)
    pd.concat(frames).to_parquet(DATA / "cell_towers.parquet", index=False)

    conn.close()
    for f in sorted(DATA.glob("*.parquet")):
        print(f.name, len(pd.read_parquet(f)), f"{f.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--connection", default="TIB")
    main(p.parse_args().connection)
