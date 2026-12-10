import argparse

from qod_cli.config import load_settings
from qod_cli.sql import SqlClient


def main() -> None:
    parser = argparse.ArgumentParser(description="Query QoD Flight SQL using an AWS role.")
    parser.add_argument("--profile", required=True, help="QoD connection profile")
    args = parser.parse_args()

    settings = load_settings(args.profile, overrides={"aws_iam": True})
    with SqlClient.connect(settings) as client:
        print(client.query("SELECT 1").to_pylist())


if __name__ == "__main__":
    main()
