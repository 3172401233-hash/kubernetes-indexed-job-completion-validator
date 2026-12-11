#!/usr/bin/env python3
import sys

from indexed_job_completion_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:] or ["demo"]))
