import threading
import unittest
from unittest.mock import patch, MagicMock, Mock

import databricks.sql.cloudfetch.download_manager as download_manager
from databricks.sql.types import SSLOptions
from databricks.sql.thrift_api.TCLIService.ttypes import TSparkArrowResultLink


class DownloadManagerTests(unittest.TestCase):
    """
    Unit tests for checking download manager logic.
    """

    def create_download_manager(
        self, links, max_download_threads=10, lz4_compressed=True
    ):
        mock_http_client = MagicMock()
        return download_manager.ResultFileDownloadManager(
            links,
            max_download_threads,
            lz4_compressed,
            ssl_options=SSLOptions(),
            session_id_hex=Mock(),
            statement_id=Mock(),
            chunk_id=0,
            http_client=mock_http_client,
        )

    def create_result_link(
        self,
        file_link: str = "fileLink",
        start_row_offset: int = 0,
        row_count: int = 8000,
        bytes_num: int = 20971520,
    ):
        return TSparkArrowResultLink(
            file_link, None, start_row_offset, row_count, bytes_num
        )

    def create_result_links(self, num_files: int, start_row_offset: int = 0):
        result_links = []
        for i in range(num_files):
            file_link = "fileLink_" + str(i)
            result_link = self.create_result_link(
                file_link=file_link, start_row_offset=start_row_offset
            )
            result_links.append(result_link)
            start_row_offset += result_link.rowCount
        return result_links

    def test_add_file_links_zero_row_count(self):
        links = [self.create_result_link(row_count=0, bytes_num=0)]
        manager = self.create_download_manager(links)

        assert (
            len(manager._pending_links) == 0
        )  # the only link supplied contains no data, so should be skipped
        assert len(manager._download_tasks) == 0

    def test_add_file_links_success(self):
        links = self.create_result_links(num_files=10)
        manager = self.create_download_manager(links)

        assert len(manager._pending_links) == len(links)
        assert len(manager._download_tasks) == 0

    @patch("concurrent.futures.ThreadPoolExecutor.submit")
    def test_schedule_downloads(self, mock_submit):
        max_download_threads = 4
        links = self.create_result_links(num_files=10)
        manager = self.create_download_manager(
            links, max_download_threads=max_download_threads
        )

        manager._schedule_downloads()
        assert mock_submit.call_count == max_download_threads
        assert len(manager._pending_links) == len(links) - max_download_threads
        assert len(manager._download_tasks) == max_download_threads

    def test_returns_file_without_waiting(self):
        """
        Each file is returned while its download is still running, in link order, with the
        max_download_threads window refilled once per returned file. Prevents scheduling and
        prefetch regressions now that the caller no longer waits for a finished download.
        """
        downloads_released = threading.Event()

        def run(handler):
            assert downloads_released.wait(timeout=10), "downloads were never released"
            handler.file.batches.finish()
            return handler.file

        links = self.create_result_links(num_files=5)
        manager = self.create_download_manager(links, max_download_threads=2)
        with patch.object(
            download_manager.ResultSetDownloadHandler,
            "run",
            autospec=True,
            side_effect=run,
        ):
            try:
                first = manager.get_next_downloaded_file(0)
                assert first.start_row_offset == 0
                assert len(manager._download_tasks) == 1
                assert len(manager._pending_links) == 3

                second = manager.get_next_downloaded_file(8000)
                assert second.start_row_offset == 8000
                assert [h.link.startRowOffset for h in manager._download_tasks] == [
                    16000
                ]
                assert len(manager._pending_links) == 2
            finally:
                downloads_released.set()

            # The returned files are the ones the download workers finish
            assert first.batches.next_batch() is None
            assert second.batches.next_batch() is None

            manager._shutdown_manager()
            assert manager._pending_links == []
            assert manager.get_next_downloaded_file(16000) is None
