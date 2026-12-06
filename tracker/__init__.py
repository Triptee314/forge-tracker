import pathlib
import sys

# The generated contract code lives in ../gen. Add it to Python's import path.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "gen"))