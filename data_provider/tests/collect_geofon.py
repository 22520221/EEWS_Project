
import numpy as np
from pathlib import Path
from obspy import UTCDateTime
from obspy.clients.seedlink.easyseedlink import EasySeedLinkClient


OUTPUT_DIR = Path("data_provider/data/geofon")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

timestamp = UTCDateTime().strftime("%Y%m%d_%H%M%S")

OUTPUT_FILE = OUTPUT_DIR / f"GE_MORC_BHZ_{timestamp}.mseed"


class GEOFONCollector(EasySeedLinkClient):

    def __init__(self, *args, **kwargs):
        self.packet_count = 0
        self.sample_count = 0
        super().__init__(*args, **kwargs)

    def on_data(self, trace):

        # Normalize data type and byte order
        trace.data = np.ascontiguousarray(
            trace.data, dtype=np.int32
        )

        # Save seismic data
        with open(OUTPUT_FILE, "ab") as file:
            trace.write(
                file,
                format="MSEED",
                encoding="STEIM2"
            )

        self.packet_count += 1
        self.sample_count += trace.stats.npts

        print(
            f"Packet: {self.packet_count} | "
            f"Samples: {trace.stats.npts} | "
            f"Total samples: {self.sample_count}"
        )

        print(trace)


client = GEOFONCollector(
    "geofon.gfz.de:18000",
    autoconnect=False
)

client.conn.timeout = 30

try:
    client.connect()

    client.select_stream("GE", "MORC", "BHZ")

    print("Collecting seismic data...")
    print("Output file:", OUTPUT_FILE)

    client.run()

except KeyboardInterrupt:
    print("\nCollection stopped.")

finally:
    client.close()

    print("Total packets:", client.packet_count)
    print("Total samples:", client.sample_count)

    if client.packet_count > 0:
        print("Saved file:", OUTPUT_FILE)
        print("File size:", OUTPUT_FILE.stat().st_size, "bytes")
    else:
        print("No seismic data saved.")
