from time import sleep

import pytest

from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core.cloud_connector import AsyncCloudConnector, CloudConnector, LocalCloudConnector
from expidite_rpi.utils.cloud_journal import CloudJournal
from expidite_rpi.utils.journal import Journal

logger = root_cfg.setup_logger("expidite")
root_cfg.ST_MODE = root_cfg.SOFTWARE_TEST_MODE.TESTING


##############################################################################################################
# Test CloudJournal & Journal
#
# The CloudJournal is a Journal that automatically uploads to the cloud.
##############################################################################################################
class Test_CloudJournal:
    @pytest.mark.unittest
    def test_CloudJournal(self) -> None:
        """Exercise the CloudJournal against the local cloud emulator."""
        logger.info("Run test_CloudJournal test")

        cc = CloudConnector.get_instance(root_cfg.CLOUD_TYPE)
        assert isinstance(cc, LocalCloudConnector)

        cj = self._write_and_download(cc, settle_seconds=0)

        # Stop the worker thread so we exit
        cj.manager.stop()
        # Stop the cloudconnector
        cc.shutdown()

    def test_CloudJournal_azure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Exercise the CloudJournal against real cloud storage.

        Not a unit test: it needs the storage key in keys.env, and it writes to that storage account.
        """
        logger.info("Run test_CloudJournal_azure test")

        monkeypatch.setattr(root_cfg, "CLOUD_TYPE", root_cfg.CloudType.AZURE)
        cc = CloudConnector.get_instance(root_cfg.CloudType.AZURE)
        assert isinstance(cc, AsyncCloudConnector)

        # Uploads are asynchronous, so we need to wait for the worker thread
        self._write_and_download(cc, settle_seconds=1)

        ######################################################################################################
        # Repeat after having changed the reqd_columns.
        # We'll only ever encounter this when we change the coded definition.
        ######################################################################################################
        # Because CC only checks for mismatched columns when it is first writing to a new file, we need to
        # delete it's cache of known files.
        cc._validated_append_files = {}

        test_journal_path = root_cfg.TMP_DIR / "test.csv"
        reqd_columns = ["field1", "field2", "field3", "field4"]
        test_data = {"field1": 1, "field2": 2, "field3": 3, "field4": 4}
        cj = CloudJournal(
            test_journal_path,
            root_cfg.my_device.cc_for_upload,
            reqd_columns=reqd_columns,
        )
        cj.add_row(test_data)
        cj.flush_all()
        sleep(2)

        # Download the file again to check the data integrity. This will fail if pandas can't parse the file.
        cj.download()

        # Stop the worker thread so we exit
        cj.manager.stop()
        # Stop the cloudconnector
        cc.shutdown()

    def _write_and_download(self, cc: CloudConnector, settle_seconds: float) -> CloudJournal:
        """Write rows to a CloudJournal and read them back, pausing settle_seconds after each write."""
        # Create test data
        reqd_columns = ["field1", "field2", "field3"]
        test_data = {"field1": 1, "field2": 2, "field3": 3}
        test_journal_path = root_cfg.TMP_DIR / "test.csv"

        # Delete any old files locally and in the cloud
        if test_journal_path.exists():
            test_journal_path.unlink()
        if cc.exists(root_cfg.my_device.cc_for_upload, test_journal_path.name):
            cc.delete(root_cfg.my_device.cc_for_upload, test_journal_path.name)

        test_journal = Journal(test_journal_path, reqd_columns=reqd_columns)

        test_journal.add_row(test_data)
        test_journal.save()

        # Create the CloudJournal and add the test data
        cj = CloudJournal(
            test_journal_path,
            root_cfg.my_device.cc_for_upload,
            reqd_columns=reqd_columns,
        )
        sleep(settle_seconds)

        cj.add_rows_from_df(test_journal.as_df())
        cj.flush_all()
        sleep(settle_seconds)

        # Check that the file exists in the cloud
        cj.download()
        cj.add_rows(test_journal.get_data())
        cj.flush_all()

        # Test a mismatch between local and existing columns
        # This will succeed because field4 will be dropped because it's not in the reqd_columns
        test_data["field4"] = 4
        cj.add_row(test_data)
        cj.flush_all()
        sleep(2 * settle_seconds)

        # Download the file again to check the data integrity. This will fail if pandas can't parse the file.
        cj.download()
        return cj
