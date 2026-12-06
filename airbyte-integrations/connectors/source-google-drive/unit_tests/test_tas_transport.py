#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import io
import unittest
from unittest.mock import Mock

import httplib2
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from source_google_drive.tas_transport import TasTransport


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
