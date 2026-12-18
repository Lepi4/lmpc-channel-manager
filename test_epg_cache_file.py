import gzip
import os
import pathlib
import sqlite3
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET

CM_DIR = pathlib.Path(__file__).resolve().parent
# Load only EpgCache + helpers cleanly by importing channel_manager
import sys
sys.path.insert(0, str(CM_DIR))
import channel_manager as cm


class EpgCacheFileTests(unittest.TestCase):
    def _init_db(self, path: str, enabled_epg_id: str = "ch1"):
        con = cm.open_db(path)
        try:
            con.execute(
                "INSERT INTO channels(id, name, name_norm, epg_id, enabled) VALUES('c1', 'Channel 1', 'channel 1', ?, 1)",
                (enabled_epg_id,),
            )
            con.commit()
        finally:
            con.close()

    def _sample_xml(self) -> bytes:
        now = time.time()
        fmt = lambda ts: time.strftime("%Y%m%d%H%M%S +0000", time.gmtime(ts))
        return f'''<?xml version="1.0" encoding="utf-8"?>
<tv>
  <channel id="ch1"><display-name>Channel One</display-name><icon src="http://ico/1.png"/></channel>
  <channel id="ch2"><display-name>Channel Two</display-name></channel>
  <programme channel="ch1" start="{fmt(now - 600)}" stop="{fmt(now + 1800)}"><title>Live Show</title></programme>
  <programme channel="ch2" start="{fmt(now - 600)}" stop="{fmt(now + 1800)}"><title>Other Show</title></programme>
</tv>'''.encode("utf-8")

    def test_ttl_is_12_hours(self):
        self.assertEqual(cm.EPG_TTL_SECONDS, 43200)

    def test_plain_and_gzip_xml_stream_to_disk_and_preserve_on_broken_xml(self):
        with tempfile.TemporaryDirectory(prefix="epg-test-", ignore_cleanup_errors=True) as tmp:
            db_path = os.path.join(tmp, "channels.db")
            self._init_db(db_path, "ch1")
            out_path = os.path.join(tmp, "epg_filtered.xml")

            for is_gz in (False, True):
                raw_path = os.path.join(tmp, "epg_raw.tmp")
                payload = self._sample_xml()
                if is_gz:
                    with gzip.open(raw_path, "wb") as f:
                        f.write(payload)
                else:
                    with open(raw_path, "wb") as f:
                        f.write(payload)

                ok, prog_cache, ch_count = cm.EpgCache._parse_and_filter_file(raw_path, db_path, out_path)
                self.assertTrue(ok)
                self.assertEqual(ch_count, 2)
                self.assertFalse(os.path.exists(raw_path))
                self.assertTrue(os.path.isfile(out_path))
                tree = ET.parse(out_path)
                ch_ids = [el.get("id") for el in tree.getroot().findall("channel")]
                self.assertEqual(ch_ids, ["ch1"])
                progs = [el.get("channel") for el in tree.getroot().findall("programme")]
                self.assertEqual(progs, ["ch1"])
                self.assertIn("ch1", prog_cache)
                self.assertEqual(prog_cache["ch1"][0][2], "Live Show")

            # Broken XML must NOT overwrite existing epg_filtered.xml or epg_channels
            bad_raw = os.path.join(tmp, "epg_raw.tmp")
            with open(bad_raw, "wb") as f:
                f.write(b"<tv><broken")
            ok_bad, _, cnt_bad = cm.EpgCache._parse_and_filter_file(bad_raw, db_path, out_path)
            self.assertFalse(ok_bad)
            self.assertEqual(cnt_bad, 0)
            self.assertFalse(os.path.exists(bad_raw))
            self.assertTrue(os.path.isfile(out_path))
            con = sqlite3.connect(db_path)
            self.assertEqual(con.execute("SELECT count(*) FROM epg_channels").fetchone()[0], 2)
            con.close()

            # invalidate_filtered marks invalid without deleting file on disk
            ec = cm.EpgCache()
            ec._filtered_path = out_path
            ec._filtered_valid = True
            ec.invalidate_filtered()
            self.assertFalse(ec._filtered_valid)
            self.assertTrue(os.path.isfile(out_path))


if __name__ == "__main__":
    unittest.main()
