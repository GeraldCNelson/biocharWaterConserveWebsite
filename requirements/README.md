# Python Requirements

## base.txt
Packages required to run the Biochar Water Conservation website.
Production on Python 3.12 continues to install from the repository root's
`requirements.txt`, which includes `base.txt`.

## test-py314.txt

Complete package pins for the website and PakBus acquisition environment
verified on the Ubuntu 26.04 x86_64 test server with CPython 3.14.4.
From the repository root, recreate it in a fresh virtual environment:

```bash
python3.14 -m venv .venv-py314
.venv-py314/bin/python -m pip install -r requirements/test-py314.txt
.venv-py314/bin/python -m pip check
```

## geospatial.txt
Additional packages for GIS, LiDAR, DEM processing, and terrain analysis.

## dev.txt
Development tools including pytest, Ruff, MyPy, Pyright, and Playwright.

Install examples:

pip install -r requirements/base.txt
pip install -r requirements/geospatial.txt
pip install -r requirements/dev.txt
