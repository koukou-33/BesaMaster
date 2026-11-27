"""Minimal entry point; domain commands will follow reviewed data contracts."""

import argparse

from srs_agent import __version__


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="srs-agent",
        description="BesaMaster bootstrap CLI. Diagnostic commands are not implemented yet.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.parse_args()
    parser.print_help()
    return 0
