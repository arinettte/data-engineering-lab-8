"""Выгрузка нужных колонок Silver из снапшота, использованного в ДЗ 7."""
import argparse
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog

SNAPSHOT_ID = 485753615973484463
FIELDS = (
    "vacancy_id", "name", "description", "published_at", "snapshot_date",
    "area", "salary_from", "salary_to", "salary_net_rur", "role",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab6-state", type=Path,
                        default=Path.home() / "projects/data-engineering-lab-6/work/local/default")
    parser.add_argument("--output", type=Path,
                        default=Path(__file__).resolve().parent / "work/silver_lab8.parquet")
    args = parser.parse_args()
    state = args.lab6_state.expanduser().resolve()
    db = state / "catalog.db"
    if not db.is_file():
        parser.error(f"Не найден существующий SQLite-каталог: {db}")
    cat = load_catalog("lab6", type="sql", uri=f"sqlite:///{db}",
                       warehouse=(state / "warehouse").as_uri(),
                       **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})
    table = cat.load_table("lake.silver")
    data = table.scan(snapshot_id=SNAPSHOT_ID, selected_fields=FIELDS).to_arrow()
    if data.num_rows != 2546:
        raise ValueError(f"Ожидалось 2546 строк, получено {data.num_rows}")
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(data, output, compression="zstd")
    print(f"Таблица: {table.name()}; snapshot_id={SNAPSHOT_ID}")
    print(f"Количество строк: {data.num_rows}")
    print(f"Файл: {output}; размер: {output.stat().st_size} байт")


if __name__ == "__main__":
    main()
