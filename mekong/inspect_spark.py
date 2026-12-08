"""Open the project Spark session and an interactive Python prompt."""
import argparse
import code
from mekong.spark import create_spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--master', required=True)
    parser.add_argument('--source', required=True)
    args = parser.parse_args()
    spark = create_spark(args.master)
    try:
        data = spark.read.parquet(args.source)
        data.createOrReplaceTempView('du_lieu_ngap')
        spark.sql('SELECT policy, COUNT(*) AS so_dong FROM du_lieu_ngap GROUP BY policy').show()
        print('Spark UI:', spark.sparkContext.uiWebUrl, flush=True)
        code.interact(
            banner="""Nhap Python/PySpark tai >>>. Bang SQL: du_lieu_ngap.
Vi du: spark.sql('SELECT policy, COUNT(*) FROM du_lieu_ngap GROUP BY policy').show()
Thoat bang exit() hoac Ctrl+Z roi Enter.""",
            local={'spark': spark, 'df': data},
        )
    except KeyboardInterrupt:
        pass
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
