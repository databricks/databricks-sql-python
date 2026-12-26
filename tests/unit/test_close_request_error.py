from unittest.mock import Mock

from databricks.sql.backend.types import CommandState
from databricks.sql.exc import RequestError
from databricks.sql.result_set import ResultSet
from databricks.sql.session import Session


def test_session_close_with_message_only_request_error():
    session = Mock(is_open=True)
    session.backend.close_session.side_effect = RequestError("connection closed")
    Session.close(session)
    assert session.is_open is False
    session.backend.close_session.assert_called_once()


def test_result_close_with_message_only_request_error():
    result = Mock(has_been_closed_server_side=False)
    result.connection.open = True
    result.backend.close_command.side_effect = RequestError("connection closed")
    ResultSet.close(result)
    assert result.has_been_closed_server_side is True
    assert result.status == CommandState.CLOSED
    result.backend.close_command.assert_called_once()
