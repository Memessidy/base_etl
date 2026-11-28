"""Settings for local Python scripts; Docker tasks read os.environ directly."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env", override=False)

# Keep the original names for existing imports.
access = os.environ["S3_ACCESS_KEY"]
secret = os.environ["S3_SECRET_KEY"]
endpoint_url = os.environ["S3_ENDPOINT_URL"]
bucket = os.environ["S3_BUCKET"]
