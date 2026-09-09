"""Run obs-api with its service defaults and the standard Uvicorn CLI options."""

import os
import sys

import uvicorn

if __name__ == "__main__":
    os.environ.setdefault("UVICORN_PORT", "9001")
    uvicorn.main(["app.main:app", *sys.argv[1:]], prog_name="python -m app")
