#!/usr/bin/env python3
"""Local SIRI webhook (consumer address) that logs everything Anshar pushes to a subscription.

Each POST is answered with 200, saved as <out>/<seq>-<type>.xml and summarised on stdout, e.g.
  13:02:11 #0001 ServiceDelivery/ET  412 KB  138 journeys  sub=local-test-et  producer=at:obb  e.g. at:obb:...:644:2026-12-13

Usage: scripts/oebb/webhook-receiver.py [--port 18080] [--out target/siri-webhook] [--pretty] [--quiet]
Standard library only.
"""
import argparse
import datetime
import http.server
import itertools
import pathlib
import threading
import xml.dom.minidom
import xml.etree.ElementTree as ET

NS = "{http://www.siri.org.uk/siri}"


def summarise(body):
    try:
        root = ET.fromstring(body)
    except ET.ParseError as e:
        return "unparseable", f"XML error: {e}"
    version = root.get("version", "?")
    child = next(iter(root), None)
    kind = child.tag.replace(NS, "") if child is not None else "empty"
    details = [f"siri={version}"]
    if kind == "ServiceDelivery":
        producer = root.findtext(f"{NS}ServiceDelivery/{NS}ProducerRef")
        types = {d.tag.replace(NS, "").replace("Delivery", "") for d in child if d.tag.endswith("Delivery")}
        journeys = root.findall(f".//{NS}EstimatedVehicleJourney")
        refs = [j.findtext(f"{NS}FramedVehicleJourneyRef/{NS}DatedVehicleJourneyRef") for j in journeys]
        subscription = root.findtext(f".//{NS}SubscriptionRef")
        kind += "/" + ("+".join(sorted(types)) or "-")
        details += [f"{len(journeys)} journeys", f"sub={subscription}", f"producer={producer}"]
        if root.findtext(f"{NS}ServiceDelivery/{NS}MoreData") == "true":
            details.append("MoreData")
        if refs:
            details.append("e.g. " + ", ".join(r for r in refs[:2] if r))
    elif kind == "HeartbeatNotification":
        details.append(f"producer={child.findtext(f'{NS}ProducerRef')}")
        details.append(f"status={child.findtext(f'{NS}Status')}")
    elif kind == "TerminateSubscriptionResponse" or kind == "SubscriptionTerminatedNotification":
        details.append(f"sub={root.findtext(f'.//{NS}SubscriptionRef')}")
    return kind, "  ".join(details)


class Receiver(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    counter = itertools.count(1)
    lock = threading.Lock()
    out: pathlib.Path
    pretty = False
    quiet = False

    def _body(self):
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            data = bytearray()
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip(), 16)
                if size == 0:
                    while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                        pass
                    return bytes(data)
                data += self.rfile.read(size)
                self.rfile.readline()
        return self.rfile.read(int(self.headers.get("Content-Length", 0)))

    def _ok(self):
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        body = self._body()
        self._ok()
        with self.lock:
            seq = next(self.counter)
        kind, details = summarise(body)
        name = f"{seq:05d}-{kind.replace('/', '_').replace('+', '_')}.xml"
        content = body
        if self.pretty:
            try:
                content = xml.dom.minidom.parseString(body).toprettyxml(indent="  ").encode()
            except Exception:
                pass
        (self.out / name).write_bytes(content)
        if not self.quiet or not kind.startswith("ServiceDelivery"):
            now = datetime.datetime.now().strftime("%H:%M:%S")
            print(f"{now} #{seq:04d} {kind:<34} {len(body) // 1024:>6} KB  {details}", flush=True)

    # Anshar probes the consumer address before accepting a re-subscription
    def do_HEAD(self):
        self._ok()

    do_GET = do_HEAD

    def log_message(self, *args):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--out", default=str(pathlib.Path(__file__).resolve().parents[2] / "target" / "siri-webhook"))
    parser.add_argument("--pretty", action="store_true", help="store indented XML")
    parser.add_argument("--quiet", action="store_true", help="only print non-delivery messages (heartbeats etc.)")
    args = parser.parse_args()

    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    Receiver.out, Receiver.pretty, Receiver.quiet = out, args.pretty, args.quiet
    server = http.server.ThreadingHTTPServer((args.bind, args.port), Receiver)
    print(f"SIRI webhook listening on http://{args.bind}:{args.port}/siri - messages saved to {out}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
