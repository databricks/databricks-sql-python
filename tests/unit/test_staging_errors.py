from io import BytesIO
from unittest.mock import Mock

import pytest

from databricks.sql.client import Cursor
from databricks.sql.exc import OperationalError


@pytest.mark.parametrize("operation", ["PUT", "GET", "REMOVE"])
@pytest.mark.parametrize(
    "body, expected",
    [
        (b"bad \xff response", "bad \ufffd response"),
        ("拒否".encode(), "拒否"),
        (b"", ""),
    ],
)
def test_staging_http_error_preserves_status_and_message(
    operation, body, expected, tmp_path
):
    cursor = Cursor(connection=Mock(), backend=Mock())
    cursor.connection.http_client.request.return_value = Mock(status=403, data=body)
    url = "https://example.com/file"
    destination = tmp_path / "download"

    with pytest.raises(OperationalError) as exc:
        if operation == "PUT":
            cursor._handle_staging_put_stream(url, BytesIO(b"data"))
        elif operation == "GET":
            cursor._handle_staging_get(str(destination), url)
        else:
            cursor._handle_staging_remove(url)

    assert f"403-{expected}" in str(exc.value)
    assert not destination.exists()
