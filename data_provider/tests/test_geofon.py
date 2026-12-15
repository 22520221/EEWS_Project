from obspy.clients.seedlink.easyseedlink import EasySeedLinkClient


class GEOFONClient(EasySeedLinkClient):

    def on_data(self, trace):
        print("\nReceived seismic data:")
        print(trace)
        print("Network:", trace.stats.network)
        print("Station:", trace.stats.station)
        print("Channel:", trace.stats.channel)
        print("Sampling rate:", trace.stats.sampling_rate)
        print("Number of samples:", trace.stats.npts)
        print("Start time:", trace.stats.starttime)
        print("End time:", trace.stats.endtime)
        print("First 10 samples:", trace.data[:10])


client = GEOFONClient(
    "geofon.gfz.de:18000",
    autoconnect=False
)

client.conn.timeout = 30

print("Connecting to GEOFON...")

client.connect()

print("Connected to GEOFON!")

client.select_stream("GE", "MORC", "BHZ")

print("Waiting for seismic data...")

client.run()