"""Lead poll fallback: when the main token can't read a page, its forms and leads are read with the page's sending
token from Parameter Store (/meta-webhook/messenger-send-token/<page id>)."""

import sys
from unittest.mock import MagicMock, patch

import pytest

if not isinstance(sys.modules.get("boto3"), MagicMock):
    _mock_boto3 = MagicMock()
    sys.modules["boto3"] = _mock_boto3
    sys.modules["boto3.dynamodb"] = _mock_boto3.dynamodb
    sys.modules["boto3.dynamodb.conditions"] = _mock_boto3.dynamodb.conditions

from meta_api import client  # noqa: E402

FORMS = [{"id": "f1", "name": "Form", "status": "ACTIVE"}]


@pytest.fixture(autouse=True)
def fresh():
    client._main_missing_until.clear()
    ssm = MagicMock()
    ssm.get_parameter.return_value = {"Parameter": {"Value": "send-token"}}
    with patch.object(sys.modules["boto3"], "client", return_value=ssm):
        yield ssm


def test_main_token_works_and_the_fallback_is_not_read(fresh):
    with patch.object(client, "get_page_token", return_value="main-token"), \
         patch.object(client, "_fetch_leadgen_forms", return_value=FORMS) as forms, \
         patch.object(client, "_fetch_form_leads", return_value=[{"id": "l1"}]) as leads:
        assert client.get_leadgen_forms("p1", "Gorilla") == FORMS
        assert client.get_form_leads("f1", "p1", 1, 2) == [{"id": "l1"}]
    assert forms.call_args.args[1] == "main-token"
    assert leads.call_args.args[2] == "main-token"
    fresh.get_parameter.assert_not_called()


def test_page_missing_from_the_main_token_uses_the_fallback(fresh):
    missing = ValueError("Page token not found for page_id=p1")
    with patch.object(client, "get_page_token", side_effect=missing) as main, \
         patch.object(client, "_fetch_leadgen_forms", return_value=FORMS) as forms, \
         patch.object(client, "_fetch_form_leads", return_value=[{"id": "l1"}]) as leads:
        assert client.get_leadgen_forms("p1", "Movers95") == FORMS
        assert client.get_form_leads("f1", "p1", 1, 2) == [{"id": "l1"}]
        assert client.get_form_leads("f2", "p1", 1, 2) == [{"id": "l1"}]
    assert forms.call_args.args[1] == "send-token"
    assert all(call.args[2] == "send-token" for call in leads.call_args_list)
    fresh.get_parameter.assert_called_with(Name="/meta-webhook/messenger-send-token/p1", WithDecryption=True)
    # The main token is asked once for the page in a run, not once per form.
    assert main.call_count == 1


def test_no_fallback_saved_returns_nothing(fresh):
    fresh.get_parameter.side_effect = Exception("ParameterNotFound")
    with patch.object(client, "get_page_token", side_effect=ValueError("not found")), \
         patch.object(client, "_fetch_leadgen_forms") as forms:
        assert client.get_leadgen_forms("p1") == []
    forms.assert_not_called()


def test_main_token_refused_twice_then_fallback(fresh):
    import io
    import urllib.error

    def refused(*args, **kwargs):
        raise urllib.error.HTTPError("u", 400, "bad", {}, io.BytesIO(b'{"error":{"type":"OAuthException"}}'))

    with patch.object(client, "get_page_token", return_value="main-token"), \
         patch.object(client, "_invalidate_page_token") as invalidate, \
         patch.object(client, "_fetch_form_leads", side_effect=[refused, refused, [{"id": "l1"}]]) as leads:
        leads.side_effect = [urllib.error.HTTPError("u", 400, "bad", {}, io.BytesIO(b"OAuthException")),
                             urllib.error.HTTPError("u", 400, "bad", {}, io.BytesIO(b"OAuthException")),
                             [{"id": "l1"}]]
        assert client.get_form_leads("f1", "p1", 1, 2) == [{"id": "l1"}]
    invalidate.assert_called_once_with("p1")
    assert [call.args[2] for call in leads.call_args_list] == ["main-token", "main-token", "send-token"]
