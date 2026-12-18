
import argparse
import json
import zipfile
from pathlib import Path


def generate_zip(record_count, output_path):

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    valid_count = 0
    invalid_count = 0
    uncompressed_bytes = 0

    print(f"Generating {record_count:,} records...")

    with zipfile.ZipFile(
        output_path,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
        compresslevel=6,
        allowZip64=True,
    ) as archive:

        with archive.open(
            "transactions.jsonl",
            mode="w",
            force_zip64=True,
        ) as output:

            for i in range(1, record_count + 1):

                transaction = {
                    "transaction_id": f"TXN-{i:09d}",
                    "customer_id": f"CUST-{i % 10000:05d}",
                    "amount": round((i % 100000) / 100, 2),
                    "currency": "USD",
                }

                # Every 10th record is intentionally invalid.
                if i % 10 == 0:
                    transaction["amount"] = -100
                    invalid_count += 1
                else:
                    valid_count += 1

                line = (
                    json.dumps(
                        transaction,
                        separators=(",", ":"),
                    ) + "\n"
                ).encode("utf-8")

                output.write(line)
                uncompressed_bytes += len(line)

                if i % 100000 == 0:
                    print(f"Generated {i:,} records")

    print("\nGeneration completed")
    print(f"Output: {output_path}")
    print(f"Total records: {record_count:,}")
    print(f"Valid records: {valid_count:,}")
    print(f"Invalid records: {invalid_count:,}")
    print(
        f"Uncompressed size: "
        f"{uncompressed_bytes / 1024**2:.2f} MiB"
    )
    print(
        f"ZIP size: "
        f"{output_path.stat().st_size / 1024**2:.2f} MiB"
    )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--records",
        type=int,
        default=500000,
    )

    parser.add_argument(
        "--output",
        default="testdata/crash-recovery.zip",
    )

    args = parser.parse_args()

    if args.records <= 0:
        parser.error("--records must be positive")

    generate_zip(args.records, args.output)
