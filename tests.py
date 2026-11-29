"""Offline release checks using a temporary database and an in-process HTTP client."""
import asyncio, importlib.util, json, os, pathlib, re, sqlite3, tempfile, unittest
from contextlib import closing
from aiohttp.test_utils import TestClient, TestServer
os.environ['CHANNEL_MANAGER_CONFIG']=str(pathlib.Path(tempfile.gettempdir())/'lmpc-nonexistent-test-config.json')
import channel_manager as cm

class Release(unittest.IsolatedAsyncioTestCase):
 async def asyncSetUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.db=str(pathlib.Path(self.tmp.name)/'channels.db')
  self.previous_db=cm.CONFIG['db_path'];cm.CONFIG['db_path']=self.db
  cm._first_run_setup(self.db);self.tsb=cm.TsbDaemon(self.db)
  self.client=TestClient(TestServer(cm.make_app(self.tsb)));await self.client.start_server()
 async def asyncTearDown(self):
  await self.client.close();cm.CONFIG['db_path']=self.previous_db;self.tmp.cleanup()
 async def test_no_bundled_accounts_or_sources(self):
  self.assertEqual(cm._DEFAULT_SOURCES,[])
  r=await self.client.get('/api/sources');self.assertEqual((await r.json())['sources'],[])
 async def test_default_audio_normalization_is_off(self):
  self.assertEqual(cm._audio_fix_filter('fixture'),(None,0.0))
 async def test_playlist_and_status_on_clean_database(self):
  r=await self.client.get('/playlist.m3u8');self.assertEqual(r.status,200);self.assertIn('#EXTM3U',await r.text())
  r=await self.client.get('/tsb/status');self.assertEqual(r.status,200);self.assertEqual((await r.json())['total_clients'],0)
 async def test_truncated_epg_preserves_last_good_programme(self):
  cache=cm.EpgCache()
  good=b'<tv><channel id="one"><display-name>One</display-name></channel><channel id="two"><display-name>Two</display-name></channel></tv>'
  broken=b'<tv><channel id="one"><display-name>One</display-name></channel><programme'
  async def fetch_good(_):
   return good
  async def fetch_broken(_):
   return broken
  cache._fetch=fetch_good
  await cache.refresh_epg_channels(self.db)
  before=cache._xml_filtered
  self.assertIsNotNone(before)
  cache._fetch=fetch_broken
  self.assertEqual(await cache.refresh_epg_channels(self.db),0)
  self.assertEqual(cache._xml_filtered,before)
  with closing(sqlite3.connect(self.db)) as db:
   self.assertEqual(db.execute('SELECT epg_id FROM epg_channels ORDER BY epg_id').fetchall(),[('one',),('two',)])
 async def test_package_contains_only_program_files(self):
  import build_release,tarfile
  output=pathlib.Path(self.tmp.name)/'dist';build_release.build(output)
  with tarfile.open(output/'channel-manager.tar.gz') as tf:
   names=tf.getnames();self.assertNotIn('payload/config.json',names)
   self.assertFalse(any('.db' in n for n in names));self.assertEqual(len(names),len(build_release.FILES)+1)
 async def test_no_embedded_home_endpoints(self):
  text=pathlib.Path(cm.__file__).read_text(encoding='utf-8')
  self.assertNotRegex(text,r'192\.168\.\d+\.\d+')
  self.assertNotRegex(text,r'https?://[^\s\x22\x27]+/pl/\d+/[a-zA-Z0-9]+')
 async def test_failover_closes_even_full_client_queues(self):
  session=object.__new__(cm.StreamSession)
  full=asyncio.Queue(maxsize=2);full.put_nowait(b'old-1');full.put_nowait(b'old-2')
  empty=asyncio.Queue(maxsize=2)
  session._clients=[('client-a',full),('client-b',empty)]
  session._kick_all_clients()
  self.assertIsNone(full.get_nowait())
  self.assertIsNone(empty.get_nowait())
  self.assertTrue(full.empty())
 async def test_kill_ip_closes_full_queue_without_touching_other_client(self):
  session=object.__new__(cm.StreamSession)
  full=asyncio.Queue(maxsize=1);full.put_nowait(b'old')
  other=asyncio.Queue(maxsize=1);other.put_nowait(b'keep')
  session._clients=[('client-a',full),('client-b',other)]
  session.kill_ip('client-a')
  self.assertIsNone(full.get_nowait())
  self.assertEqual(other.get_nowait(),b'keep')

if __name__=='__main__':unittest.main()
