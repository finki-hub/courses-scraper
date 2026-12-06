from inspect import signature
from unittest.mock import MagicMock, call

import pytest
import requests

from app import auth

BASE_URL = "https://courses.finki.ukim.mk"
CREDENTIAL_VALUE = "credential-value"


def _response(
    body: str = "",
    *,
    status_code: int = 200,
    location: str | None = None,
) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response._content = body.encode()
    response.raw = MagicMock()
    response.url = BASE_URL
    if location is not None:
        response.headers["Location"] = location
    return response


def test_authenticate_instance_preserves_hidden_fields_and_service_cookies() -> None:
    # Given a CAS form and a redirect chain that produced both Moodle cookies.
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    service_url = f"{BASE_URL}/login/index.php?ticket=service-ticket"
    session.get.side_effect = [
        _response(
            '<form><input type="hidden" name="execution" value="token">'
            '<input type="hidden" name="_eventId" value="submit"></form>',
        ),
        _response(),
    ]
    session.post.return_value = _response(status_code=302, location=service_url)
    cookie_session = requests.Session()
    cookie_session.cookies.set(
        "MoodleSession",
        "moodle-cookie",
        domain="courses.finki.ukim.mk",
        path="/",
        secure=True,
    )
    cookie_session.cookies.set(
        "SRVNAME",
        "server-cookie",
        domain="courses.finki.ukim.mk",
        path="/",
        secure=True,
    )
    session.cookies = cookie_session.cookies
    session.prepare_request.side_effect = cookie_session.prepare_request
    authenticate = getattr(auth, "authenticate_instance", None)

    # When the credentials are authenticated for the Courses instance.
    assert callable(authenticate)
    cookies = authenticate(
        auth.CasCredentials(username="student", password=CREDENTIAL_VALUE),
        BASE_URL,
        session_factory=lambda: session,
    )

    # Then the CAS fields are submitted and both host cookies are retained.
    assert cookies == auth.InstanceCookies(
        moodle_session="moodle-cookie",
        server_name="server-cookie",
    )
    post = session.post.call_args
    assert post.kwargs["data"] == [
        ("execution", "token"),
        ("_eventId", "submit"),
        ("username", "student"),
        ("password", CREDENTIAL_VALUE),
        ("submit", "LOGIN"),
    ]
    assert post.kwargs["allow_redirects"] is False
    assert session.get.call_args_list[-1] == call(
        service_url,
        allow_redirects=False,
        timeout=auth.REQUEST_TIMEOUT,
    )


def test_authenticate_instance_reads_only_the_login_form() -> None:
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    service_url = f"{BASE_URL}/login/index.php?ticket=service-ticket"
    session.get.side_effect = [
        _response(
            '<form><input type="hidden" name="execution" value="unrelated"></form>'
            '<form><input type="hidden" name="execution" value="token">'
            '<input type="hidden" name="_eventId" value="submit"></form>',
        ),
        _response(),
    ]
    session.post.return_value = _response(status_code=302, location=service_url)
    cookie_session = requests.Session()
    cookie_session.cookies.set(
        "MoodleSession", "moodle-cookie", domain="courses.finki.ukim.mk"
    )
    cookie_session.cookies.set(
        "SRVNAME", "server-cookie", domain="courses.finki.ukim.mk"
    )
    session.cookies = cookie_session.cookies
    session.prepare_request.side_effect = cookie_session.prepare_request

    auth.authenticate_instance(
        auth.CasCredentials("student", CREDENTIAL_VALUE),
        BASE_URL,
        session_factory=lambda: session,
    )

    assert session.post.call_args.kwargs["data"][:2] == [
        ("execution", "token"),
        ("_eventId", "submit"),
    ]


def test_authenticate_instance_rejects_missing_login_form() -> None:
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    session.get.return_value = _response("<html><p>Not a CAS login form</p></html>")

    credentials = auth.CasCredentials("student", CREDENTIAL_VALUE)
    with pytest.raises(auth.CasAuthenticationError) as caught:
        auth.authenticate_instance(
            credentials,
            BASE_URL,
            session_factory=lambda: session,
        )

    assert caught.value.reason is auth.CasAuthenticationFailure.INVALID_LOGIN_FORM
    session.post.assert_not_called()


def test_authenticate_instance_rejects_incomplete_service_cookie_set() -> None:
    # Given CAS returns only a MoodleSession cookie without the routing cookie.
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    session.get.return_value = _response(
        '<form><input type="hidden" name="execution" value="token">'
        '<input type="hidden" name="_eventId" value="submit"></form>'
    )
    session.post.return_value = _response()
    cookie_session = requests.Session()
    cookie_session.cookies.set(
        "MoodleSession",
        "moodle-cookie",
        domain="courses.finki.ukim.mk",
        path="/",
        secure=True,
    )
    session.cookies = cookie_session.cookies
    session.prepare_request.side_effect = cookie_session.prepare_request
    authenticate = getattr(auth, "authenticate_instance", None)
    error_type = getattr(auth, "CasAuthenticationError", RuntimeError)

    # When authentication completes without the expected complete cookie set.
    assert callable(authenticate)
    credentials = auth.CasCredentials(username="student", password=CREDENTIAL_VALUE)
    with pytest.raises(error_type):
        authenticate(
            credentials,
            BASE_URL,
            session_factory=lambda: session,
        )


def test_authenticate_instance_rejects_empty_service_cookie() -> None:
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    session.get.return_value = _response(
        '<form><input type="hidden" name="execution" value="token">'
        '<input type="hidden" name="_eventId" value="submit"></form>'
    )
    session.post.return_value = _response()
    cookie_session = requests.Session()
    cookie_session.cookies.set("MoodleSession", "", domain="courses.finki.ukim.mk")
    cookie_session.cookies.set(
        "SRVNAME", "server-cookie", domain="courses.finki.ukim.mk"
    )
    session.cookies = cookie_session.cookies
    session.prepare_request.side_effect = cookie_session.prepare_request

    credentials = auth.CasCredentials("student", CREDENTIAL_VALUE)
    with pytest.raises(auth.CasAuthenticationError) as caught:
        auth.authenticate_instance(
            credentials,
            BASE_URL,
            session_factory=lambda: session,
        )

    assert caught.value.missing_cookies == ("MoodleSession",)


def test_authentication_error_supports_normal_traceback_assignment() -> None:
    # Given an authentication error that may cross exception boundaries.
    error = auth.CasAuthenticationError(
        service_url=f"{BASE_URL}/login/index.php",
        reason=auth.CasAuthenticationFailure.MISSING_COOKIES,
    )

    # When Python exception machinery assigns traceback state.
    error.__traceback__ = None

    # Then the exception remains usable by context managers and test runners.
    assert error.__traceback__ is None


def test_authenticate_instance_rejects_credential_replaying_redirect() -> None:
    # Given CAS responds with a redirect that would preserve the credential POST.
    session = MagicMock(spec=requests.Session)
    session.__enter__.return_value = session
    session.get.return_value = _response(
        '<form><input type="hidden" name="execution" value="token">'
        '<input type="hidden" name="_eventId" value="submit"></form>'
    )
    session.post.return_value = _response(
        status_code=307,
        location="https://example.com/collect",
    )
    session.cookies = requests.cookies.RequestsCookieJar()
    authenticate = auth.authenticate_instance

    # When the redirect is evaluated, then credentials are never replayed.
    credentials = auth.CasCredentials("student", CREDENTIAL_VALUE)
    with pytest.raises(auth.CasAuthenticationError) as caught:
        authenticate(
            credentials,
            BASE_URL,
            session_factory=lambda: session,
        )

    assert caught.value.reason is auth.CasAuthenticationFailure.UNSAFE_REDIRECT


def test_cas_session_identifies_the_scraper() -> None:
    # Given the session the CAS login uses by default.
    default = signature(auth.authenticate_instance).parameters["session_factory"]
    assert default.default is auth.create_cas_session
    with auth.create_cas_session() as session:
        # Then it sends the scraper's User-Agent, like the profile requests.
        assert session.headers["User-Agent"] == (
            "courses-scraper/0.1.0 "
            "(+https://github.com/finki-hub/courses-scraper; profile export)"
        )
