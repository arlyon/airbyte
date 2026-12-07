#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import io
import json
import logging
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import httplib2
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from source_google_drive.spec import SourceGoogleDriveSpec
from source_google_drive.stream_reader import SourceGoogleDriveStreamReader
from source_google_drive.tas_transport import TasTransport

from airbyte_cdk.sources.file_based.file_based_stream_reader import FileReadMode


class TasTransportTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock(spec=httplib2.Http)
        self.token = "a" * 43
        self.transport = TasTransport("https://tas.example", self.token, self.client)

    def test_preserves_google_request_and_upstream_response(self):
        self.client.request.return_value = (
            httplib2.Response({"status": "429", "retry-after": "17", "set-cookie": "private"}),
            b'{"error":"rate limited"}',
        )
        response, data = self.transport.request(
            "https://www.googleapis.com/drive/v3/files?q=%27f%27%20in%20parents&pageToken=a%2fb",
            headers={"Authorization": "must not forward", "Accept": "application/json"},
        )
        self.client.request.assert_called_once_with(
            "https://tas.example/proxy/google-drive/drive/v3/files?q=%27f%27%20in%20parents&pageToken=a%2fb",
            method="GET",
            headers={"authorization": f"Bearer {self.token}", "accept": "application/json", "accept-encoding": "identity"},
            redirections=0,
        )
        self.assertEqual(response.status, 429)
        self.assertEqual(response["retry-after"], "17")
        self.assertNotIn("set-cookie", response)
        self.assertEqual(data, b'{"error":"rate limited"}')

    def test_stock_media_downloader_reads_binary_ranges(self):
        self.client.request.side_effect = [
            (httplib2.Response({"status": "206", "content-range": "bytes 0-2/6"}), b"\x00\xff\x80"),
            (httplib2.Response({"status": "206", "content-range": "bytes 3-5/6"}), b"\x81\x00\xfe"),
        ]
        service = build("drive", "v3", http=self.transport, static_discovery=True, cache_discovery=False)
        target = io.BytesIO()
        downloader = MediaIoBaseDownload(target, service.files().get_media(fileId="fixture"), chunksize=3)
        self.assertFalse(downloader.next_chunk()[1])
        self.assertTrue(downloader.next_chunk()[1])
        self.assertEqual(target.getvalue(), b"\x00\xff\x80\x81\x00\xfe")
        calls = self.client.request.call_args_list
        self.assertEqual([call.kwargs["headers"]["range"] for call in calls], ["bytes=0-2", "bytes=3-5"])
        self.assertTrue(all(call.args[0].startswith("https://tas.example/proxy/google-drive/drive/v3/files/fixture?") for call in calls))

    def test_stock_reader_uses_the_saved_folder_and_reads_a_file(self):
        reader = SourceGoogleDriveStreamReader()
        reader.config = SourceGoogleDriveSpec.parse_obj(
            {
                "folder_url": "https://drive.google.com/drive/folders/selected",
                "exclude_trashed_files": True,
                "delivery_method": {"delivery_type": "use_records_transfer"},
                "streams": [{"name": "files", "globs": ["**"], "format": {"filetype": "unstructured"}}],
                "credentials": {"auth_type": "TAS Proxy", "proxy_url": "https://tas.example", "proxy_token": self.token},
            }
        )
        text = b"body-only Drive fixture"
        listing = {
            "files": [
                {"id": "vid", "name": "Fixture video", "mimeType": "application/vnd.google-apps.vid"},
                {"id": "shortcut", "name": "Shortcut", "mimeType": "application/vnd.google-apps.shortcut"},
                {"id": "restricted", "name": "Restricted", "mimeType": "text/plain", "capabilities": {"canDownload": False}},
                {
                    "id": "fixture",
                    "name": "fixture.txt",
                    "createdTime": "2024-01-01T00:00:00.000Z",
                    "modifiedTime": "2024-01-01T00:00:00.000Z",
                    "mimeType": "text/plain",
                    "webViewLink": "https://drive.google.com/file/d/fixture/view",
                },
            ]
        }
        with patch.object(
            httplib2.Http,
            "request",
            side_effect=[
                (httplib2.Response({"status": "200", "content-type": "application/json"}), json.dumps(listing).encode()),
                (httplib2.Response({"status": "206", "content-range": f"bytes 0-{len(text) - 1}/{len(text)}"}), text),
            ],
        ) as send:
            logger = logging.getLogger(__name__)
            (file,) = reader.get_matching_files(["**"], None, logger)
            with reader.open_file(file, FileReadMode.READ_BINARY, None, logger) as result:
                self.assertEqual(result.read(), text)
        listing_url = urlsplit(send.call_args_list[0].args[0])
        self.assertEqual(listing_url.path, "/proxy/google-drive/drive/v3/files")
        self.assertEqual(parse_qs(listing_url.query)["q"], ["'selected' in parents and trashed = false"])
        self.assertIn("capabilities(canDownload)", parse_qs(listing_url.query)["fields"][0])
        download_url = urlsplit(send.call_args_list[1].args[0])
        self.assertEqual(download_url.path, "/proxy/google-drive/drive/v3/files/fixture")
        self.assertTrue(send.call_args_list[1].kwargs["headers"]["range"].startswith("bytes=0-"))

    def test_rejects_other_hosts_operations_and_redirects(self):
        for uri, method in [
            ("https://www.googleapis.com.example/drive/v3/files", "GET"),
            ("https://www.googleapis.com/drive/v3/changes", "GET"),
            ("https://www.googleapis.com/drive/v3/files/fixture", "DELETE"),
        ]:
            with self.subTest(uri=uri, method=method), self.assertRaises(ValueError):
                self.transport.request(uri, method=method)
        self.client.request.assert_not_called()
        self.client.request.return_value = (httplib2.Response({"status": "302", "location": "https://external.example/"}), b"")
        with self.assertRaises(OSError):
            self.transport.request("https://www.googleapis.com/drive/v3/files")
        self.client.request.assert_called_once()
        self.assertFalse(self.client.follow_redirects)
