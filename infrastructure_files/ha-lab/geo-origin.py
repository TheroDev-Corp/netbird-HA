"""Serve a small, checksummed GeoLite release over HTTPS inside the isolated lab."""

import gzip
import hashlib
import io
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import ssl
import tarfile
import zipfile


def release(date, city):
    source = Path("/fixture/GeoLite2-City_20240305.mmdb").read_bytes()
    source = source.replace("Linköping".encode(), city.encode())
    mmdb = io.BytesIO()
    with tarfile.open(fileobj=mmdb, mode="w") as tar:
        info = tarfile.TarInfo("GeoLite2-City.mmdb")
        info.size = len(source)
        tar.addfile(info, io.BytesIO(source))

    csv = io.BytesIO()
    with zipfile.ZipFile(csv, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(zipfile.ZipInfo("GeoLite2-City-Locations-en.csv"),
                         "geoname_id,locale_code,continent_code,continent_name,country_iso_code,"
                         "country_name,subdivision_1_iso_code,subdivision_1_name,subdivision_2_iso_code,"
                         "subdivision_2_name,city_name,metro_code,time_zone,is_in_european_union\n"
                         f"2694762,en,EU,Europe,SE,Sweden,,,,,{city},,Europe/Stockholm,1\n",
                         compress_type=zipfile.ZIP_DEFLATED)

    files = {}
    for product, suffix, payload in (
        ("GeoLite2-City", "tar.gz", gzip.compress(mmdb.getvalue(), mtime=0)),
        ("GeoLite2-City-CSV", "zip", csv.getvalue()),
    ):
        path = f"/{product}/download?suffix={suffix}"
        filename = f"{product}_{date}.{suffix}"
        files[path] = filename, payload
        checksum = hashlib.sha256(payload).hexdigest()
        files[path + ".sha256"] = filename + ".sha256", f"{checksum}  {filename}\n".encode()
    return files


class Origin(BaseHTTPRequestHandler):
    current = release("20240305", "Linköping")
    updated = release("20240306", "Vasterstad")

    def do_GET(self):
        self.reply(True)

    def do_HEAD(self):
        self.reply(False)

    def reply(self, send_body):
        if Path("/tmp/offline").exists():
            self.send_error(503)
            return
        files = self.updated if Path("/tmp/updated").exists() else self.current
        if self.path not in files:
            self.send_error(404)
            return
        filename, payload = files[self.path]
        self.send_response(200)
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if send_body:
            self.wfile.write(payload)


server = ThreadingHTTPServer(("", 8443), Origin)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain("/tls/tls.crt", "/tls/tls.key")
server.socket = tls.wrap_socket(server.socket, server_side=True)
server.serve_forever()
