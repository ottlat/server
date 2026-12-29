#!/usr/bin/env python3
"""Combine nine IPTV-ORG XMLTV feeds into compact XMLTV and gzip files."""

import gzip
import os
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

SOURCES = [
    "https://iptv-epg.org/files/epg-pe.xml",
    "https://iptv-epg.org/files/epg-co.xml",
    "https://iptv-epg.org/files/epg-ec.xml",
    "https://iptv-epg.org/files/epg-cl.xml",
    "https://iptv-epg.org/files/epg-ar.xml",
    "https://iptv-epg.org/files/epg-ve.xml",
    "https://iptv-epg.org/files/epg-mx.xml",
    "https://iptv-epg.org/files/epg-us.xml",
    "https://iptv-epg.org/files/epg-es.xml",
]
ROOT = Path(__file__).resolve().parents[1]


def fingerprint(element):
    return (
        element.tag,
        tuple(sorted(element.attrib.items())),
        (element.text or "").strip(),
        tuple(fingerprint(child) for child in element),
    )


def download(url):
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "ottlat-server-epg/1.0", "Accept-Encoding": "identity"},
    )
    error = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=90) as response:
                data = response.read()
            if not data:
                raise ValueError("respuesta vacía")
            root = ET.fromstring(data)
            if root.tag != "tv":
                raise ValueError("el documento no tiene raíz XMLTV <tv>")
            channels = [e for e in root if e.tag == "channel"]
            programmes = [e for e in root if e.tag == "programme"]
            if not channels or not programmes:
                raise ValueError(f"feed vacío: {len(channels)} canales, {len(programmes)} programas")
            if any(not e.get("id") for e in channels):
                raise ValueError("hay canales sin identificador")
            if any(not all(e.get(k) for k in ("channel", "start", "stop")) for e in programmes):
                raise ValueError("hay programas sin channel/start/stop")
            return url, root, len(channels), len(programmes)
        except Exception as exc:
            error = exc
            if attempt < 2:
                time.sleep(2 ** attempt)
    raise RuntimeError(f"Falló {url}: {error}") from error


def atomic_write(path, data):
    fd, temp_path = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=ROOT)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp_path, path)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def main():
    print(f"Descargando {len(SOURCES)} fuentes en paralelo...")
    results = {}
    with ThreadPoolExecutor(max_workers=len(SOURCES)) as executor:
        jobs = {executor.submit(download, url): url for url in SOURCES}
        for job in as_completed(jobs):
            url, root, channels, programmes = job.result()
            results[url] = root
            print(f"OK {url.rsplit('/', 1)[-1]}: {channels} canales, {programmes} programas")

    # No se genera ni publica nada si no han pasado las nueve validaciones.
    if len(results) != len(SOURCES):
        raise RuntimeError("No se validaron las nueve fuentes.")

    merged = ET.Element("tv", dict(results[SOURCES[0]].attrib))
    channels_by_id = {}
    channel_meta_seen = {}
    programme_seen = set()
    programme_rows = []
    input_channels = input_programmes = 0
    duplicate_programmes = 0

    for url in SOURCES:
        for item in results[url]:
            if item.tag == "channel":
                input_channels += 1
                channel_id = item.get("id")
                if channel_id not in channels_by_id:
                    clone = ET.fromstring(ET.tostring(item, encoding="utf-8"))
                    channels_by_id[channel_id] = clone
                    channel_meta_seen[channel_id] = {fingerprint(c) for c in clone}
                    merged.append(clone)
                else:
                    target = channels_by_id[channel_id]
                    for child in item:
                        key = fingerprint(child)
                        if key not in channel_meta_seen[channel_id]:
                            target.append(ET.fromstring(ET.tostring(child, encoding="utf-8")))
                            channel_meta_seen[channel_id].add(key)
            elif item.tag == "programme":
                input_programmes += 1
                key = fingerprint(item)
                if key in programme_seen:
                    duplicate_programmes += 1
                    continue
                programme_seen.add(key)
                clone = ET.fromstring(ET.tostring(item, encoding="utf-8"))
                programme_rows.append(clone)

    # Stable chronological order helps XMLTV clients index the schedule.
    programme_rows.sort(key=lambda p: (p.get("start", ""), p.get("channel", ""), p.get("stop", "")))
    merged.extend(programme_rows)

    channel_ids = set(channels_by_id)
    orphan_programmes = sum(1 for p in programme_rows if p.get("channel") not in channel_ids)

    xml_data = ET.tostring(merged, encoding="utf-8", xml_declaration=True)
    gz_data = gzip.compress(xml_data, compresslevel=9, mtime=0)

    # Validate both serialized outputs before replacing the currently published files.
    ET.fromstring(xml_data)
    ET.fromstring(gzip.decompress(gz_data))

    atomic_write(ROOT / "epg.xml", xml_data)
    atomic_write(ROOT / "epg.xml.gz", gz_data)

    print("Guía creada:")
    print(f"  Fuentes validadas: {len(results)}/9")
    print(f"  Canales: {input_channels} recibidos; {len(channels_by_id)} finales")
    print(f"  Programas: {input_programmes} recibidos; {len(programme_rows)} finales")
    print(f"  Duplicados exactos eliminados: {duplicate_programmes}")
    print(f"  Programas que apuntan a un canal ausente: {orphan_programmes}")
    print(f"  epg.xml: {len(xml_data):,} bytes")
    print(f"  epg.xml.gz: {len(gz_data):,} bytes")


if __name__ == "__main__":
    main()
