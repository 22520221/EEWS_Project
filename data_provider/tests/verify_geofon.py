
from pathlib import Path
from obspy import read


FILE_PATH = Path(
    "data_provider/data/geofon/"
    "GE_MORC_BHZ_20261215_121148.mseed"
)

EXPECTED_SAMPLES = 6638

print("Checking MiniSEED file...")
print("File:", FILE_PATH)
print("File size:", FILE_PATH.stat().st_size, "bytes")

stream = read(str(FILE_PATH))

print("\n--- STREAM INFORMATION ---")
print(stream)

total_samples = sum(
    trace.stats.npts for trace in stream
)

print("\n--- DATA INFORMATION ---")

for trace in stream:
    print("Trace ID:", trace.id)
    print("Sampling rate:", trace.stats.sampling_rate)
    print("Number of samples:", trace.stats.npts)
    print("Start time:", trace.stats.starttime)
    print("End time:", trace.stats.endtime)
    print("Data type:", trace.data.dtype)
    print("Minimum amplitude:", trace.data.min())
    print("Maximum amplitude:", trace.data.max())
    print("First 10 samples:", trace.data[:10])

print("\n--- INTEGRITY CHECK ---")

print("Expected samples:", EXPECTED_SAMPLES)
print("Actual samples:", total_samples)

sample_check = total_samples == EXPECTED_SAMPLES

print("Sample count check:", "PASS" if sample_check else "FAIL")

gaps = stream.get_gaps()

print("Number of gaps or overlaps:", len(gaps))

if gaps:
    stream.print_gaps()
else:
    print("Gap check: PASS")

metadata_check = all(
    trace.id == "GE.MORC..BHZ"
    and trace.stats.sampling_rate == 20.0
    for trace in stream
)

print("Metadata check:", "PASS" if metadata_check else "FAIL")

if sample_check and not gaps and metadata_check:
    print("\nFINAL RESULT: PASS")
else:
    print("\nFINAL RESULT: FAIL")
