"""Write SHA-256 hashes and byte sizes for the bundled input partitions."""
import hashlib
from pathlib import Path
import csv
ROOT=Path(__file__).resolve().parent
def write_manifest(directory,destination):
    with destination.open('w',newline='') as out:
        rows=csv.writer(out)
        rows.writerow(['filename','bytes','sha256'])
        for p in sorted(directory.iterdir()):
            if p.is_file():
                with p.open('rb') as f:
                    digest=hashlib.file_digest(f,'sha256').hexdigest()
                rows.writerow([p.name,p.stat().st_size,digest])
if __name__=='__main__':
    write_manifest(ROOT/'data',ROOT/'results'/'input_manifest.csv')
