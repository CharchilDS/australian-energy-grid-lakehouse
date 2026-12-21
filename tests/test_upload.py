import hashlib
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlparse, parse_qs

from azure.core.exceptions import ResourceExistsError, ServiceResponseError
from requests import Response

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import landing_storage as ls


class UploadTests(unittest.TestCase):
    def test_real_sdk_block_requests(self):
        requests = []

        def capture(session, request, **kwargs):
            requests.append((request, kwargs))
            response = Response()
            response.raw = Mock()
            response.raw.stream.return_value = iter(())
            response._content_consumed = True
            response.status_code = 201
            response._content = b""
            response.request = request
            response.url = request.url
            response.headers["Content-Length"] = "0"
            return response

        data = b"x" * (2 * ls.BLOCK_BYTES + 37)
        with patch("requests.Session.send", new=capture):
            ls.land_publication("https://example.blob.core.windows.net",
                                "landing", "sample.csv", data, "sample", None)
        self.assertEqual([parse_qs(urlparse(r.url).query)["comp"][0] for r,k in requests],
                         ["block", "block", "block", "blocklist"])
        self.assertEqual(b"".join(r.body for r,k in requests[:-1]), data)
        self.assertEqual(requests[-1][0].headers["If-None-Match"], "*")
        self.assertEqual(requests[-1][0].headers["x-ms-meta-sha256"], hashlib.sha256(data).hexdigest())
        self.assertEqual(requests[0][1]["timeout"], (90, 120))

    @patch.object(ls, "sleep")
    def test_lost_commit_response(self, sleep):
        client = Mock()
        client.upload_blob.side_effect = [ServiceResponseError("write timeout"),
                                          ResourceExistsError("already committed")]
        client.get_blob_properties.return_value.metadata = {"sha256": hashlib.sha256(b"same").hexdigest()}
        with patch.object(ls,"_client") as factory:
            factory.return_value.__enter__.return_value = client
            result = ls.land_publication("url","landing","file",b"same","source",None)
        self.assertEqual(result, ("Skipped identical original","file"))
        self.assertEqual(client.upload_blob.call_count, 2)
        sleep.assert_called_once_with(5)

    @patch.object(ls, "sleep")
    def test_retry_limit(self, sleep):
        client = Mock()
        client.upload_blob.side_effect = ServiceResponseError("timeout")
        with self.assertRaises(ServiceResponseError):
            ls._upload(client, b"data", {})
        self.assertEqual(client.upload_blob.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
