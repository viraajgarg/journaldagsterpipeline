"""Entry point: python run_extract.py [options]. See README.md."""
import sys
from pathlib import Path

# The embedded Python on this machine does not put the script folder on sys.path.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from journal_dagster.core.pdf2image.batch import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
