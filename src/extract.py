import os
import glob
from src.utils import get_minio

def run_extract():
    print("1. Memulai Extract (CSV -> MinIO Bronze)...")
    minio = get_minio()
    files = sorted(glob.glob("data/source/*.csv"))
    for f in files:
        name = os.path.basename(f)
        key = f"raw/{name}"
        minio.upload_file(f, "candy-bronze", key)
        print(f"   Uploaded: {key}")
    print("Extract selesai.")

if __name__ == "__main__":
    run_extract()