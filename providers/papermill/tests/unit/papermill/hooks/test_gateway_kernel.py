from __future__ import annotations

from unittest.mock import Mock

import pytest

pytest.importorskip("jupyter_server")

from airflow.providers.papermill.hooks.gateway_kernel import configure_gateway_client  # noqa: E402


@pytest.fixture
def gateway_client_mock(monkeypatch):
    from airflow.providers.papermill.hooks import gateway_kernel

    client = Mock(spec=["init_connection_args", "_connection_args"])
    client._connection_args = {}
    clear_instance = Mock()

    monkeypatch.setattr(
        gateway_kernel.GatewayClient,
        "clear_instance",
        clear_instance,
    )
    monkeypatch.setattr(
        gateway_kernel.GatewayClient,
        "instance",
        Mock(return_value=client),
    )

    return client, clear_instance


def test_configure_gateway_client_sets_https_and_connection_options(
    gateway_client_mock,
):
    client, clear_instance = gateway_client_mock

    result = configure_gateway_client(
        url="https://jupyter.example.com/user/alice",
        token="test-token",
        auth_scheme="token",
        auth_header_key="Authorization",
        verify_ssl=True,
        ca_certs="/tmp/ca.pem",
        client_cert="/tmp/client.pem",
        client_key="/tmp/client-key.pem",
        request_timeout=30,
        connect_timeout=10,
        headers={"X-Test": "value"},
    )

    clear_instance.assert_called_once_with()
    client.init_connection_args.assert_called_once_with()
    assert result is client
    assert client.url == "https://jupyter.example.com/user/alice"
    assert client.ws_url == "wss://jupyter.example.com/user/alice"
    assert client.auth_token == "test-token"
    assert client.auth_scheme == "token"
    assert client.auth_header_key == "Authorization"
    assert client.validate_cert is True
    assert client.ca_certs == "/tmp/ca.pem"
    assert client.client_cert == "/tmp/client.pem"
    assert client.client_key == "/tmp/client-key.pem"
    assert client.request_timeout == 30
    assert client.connect_timeout == 10
    assert client.headers == '{"X-Test": "value"}'


def test_configure_gateway_client_supports_disabled_ssl_verification(
    gateway_client_mock,
):
    client, _ = gateway_client_mock

    configure_gateway_client(
        url="https://jupyter.example.com",
        token="test-token",
        auth_scheme="token",
        auth_header_key="Authorization",
        verify_ssl=False,
        ca_certs=None,
        client_cert=None,
        client_key=None,
        request_timeout=30,
        connect_timeout=10,
        headers=None,
    )

    assert client.validate_cert is False
    assert client.auth_token == "test-token"
    assert client.ca_certs is None
    assert client.client_cert is None
    assert client.client_key is None


def test_configure_gateway_client_resets_previous_configuration():
    from jupyter_server.gateway.gateway_client import GatewayClient

    from airflow.providers.papermill.hooks.gateway_kernel import configure_gateway_client

    try:
        first = configure_gateway_client(
            url="https://gateway-one.example.com",
            token="fake-token-one",
            request_timeout=90,
            headers={"X-Test": "first"},
        )
        first.load_connection_args()

        second = configure_gateway_client(
            url="https://gateway-two.example.com",
            token="fake-token-two",
        )
        args = second.load_connection_args()

        assert first is not second
        assert second.url == "https://gateway-two.example.com"
        assert second.request_timeout == 42.0
        assert "X-Test" not in args["headers"]
        assert args["headers"]["Authorization"] == "token fake-token-two"
        assert args["validate_cert"] is True
    finally:
        GatewayClient.clear_instance()


@pytest.fixture
def engine_mocks(monkeypatch):
    from airflow.providers.papermill.hooks import gateway_kernel

    manager = Mock()
    manager.has_kernel = True
    manager.start_kernel = Mock()
    manager.shutdown_kernel = Mock()

    def make_manager(*, owns_kernel=True):
        manager.owns_kernel = owns_kernel
        return manager

    client = Mock()
    client.kc = Mock()
    client.execute.return_value = "executed-notebook"

    monkeypatch.setattr(
        gateway_kernel,
        "configure_gateway_client",
        Mock(),
    )
    monkeypatch.setattr(
        gateway_kernel,
        "PapermillGatewayKernelManager",
        Mock(side_effect=make_manager),
    )
    monkeypatch.setattr(
        gateway_kernel,
        "PapermillNotebookClient",
        Mock(return_value=client),
    )
    monkeypatch.setattr(
        gateway_kernel,
        "run_sync",
        lambda method: method,
    )

    return gateway_kernel, manager, client


def test_gateway_engine_starts_and_shuts_down_owned_kernel(engine_mocks):
    gateway_kernel, manager, client = engine_mocks

    result = gateway_kernel.GatewayKernelEngine.execute_managed_notebook(
        nb_man=Mock(),
        kernel_name="python3",
        gateway_url="https://jupyter.example.com",
        gateway_token="test-token",
    )

    assert result == "executed-notebook"
    gateway_kernel.configure_gateway_client.assert_called_once_with(
        url="https://jupyter.example.com",
        token="test-token",
    )
    gateway_kernel.PapermillGatewayKernelManager.assert_called_once_with(owns_kernel=True)
    gateway_kernel.PapermillNotebookClient.assert_called_once()
    client.execute.assert_called_once_with(cleanup_kc=True)
    manager.shutdown_kernel.assert_called_once_with(now=True)


def test_gateway_engine_attaches_without_shutting_down_existing_kernel(
    engine_mocks,
):
    gateway_kernel, manager, client = engine_mocks

    result = gateway_kernel.GatewayKernelEngine.execute_managed_notebook(
        nb_man=Mock(),
        kernel_name="python3",
        gateway_url="https://jupyter.example.com",
        gateway_token="test-token",
        gateway_kernel_id="existing-kernel-id",
    )

    assert result == "executed-notebook"
    manager.shutdown_kernel.assert_not_called()
    client.execute.assert_called_once_with(cleanup_kc=False)
    client.kc.stop_channels.assert_called_once_with()


def test_gateway_engine_shuts_down_owned_kernel_on_execution_failure(
    engine_mocks,
):
    gateway_kernel, manager, client = engine_mocks
    client.execute.side_effect = RuntimeError("Notebook execution failed")

    with pytest.raises(RuntimeError, match="Notebook execution failed"):
        gateway_kernel.GatewayKernelEngine.execute_managed_notebook(
            nb_man=Mock(),
            kernel_name="python3",
            gateway_url="https://jupyter.example.com",
            gateway_token="test-token",
        )

    manager.shutdown_kernel.assert_called_once_with(now=True)


def test_gateway_engine_raises_when_existing_kernel_is_missing(
    engine_mocks, monkeypatch
):
    gateway_kernel, manager, client = engine_mocks
    manager.has_kernel = False

    gateway_client = Mock()
    gateway_client.url = "https://jupyter.example.com"
    monkeypatch.setattr(
        gateway_kernel.GatewayClient,
        "instance",
        Mock(return_value=gateway_client),
    )

    with pytest.raises(ValueError, match="was not found on the gateway"):
        gateway_kernel.GatewayKernelEngine.execute_managed_notebook(
            nb_man=Mock(),
            kernel_name="python3",
            gateway_url="https://jupyter.example.com",
            gateway_token="test-token",
            gateway_kernel_id="missing-kernel-id",
        )

    gateway_kernel.PapermillNotebookClient.assert_not_called()
    manager.shutdown_kernel.assert_not_called()


def test_configure_gateway_client_passes_ca_certs_without_client_certificate():
    from jupyter_server.gateway.gateway_client import GatewayClient

    from airflow.providers.papermill.hooks.gateway_kernel import configure_gateway_client

    try:
        client = configure_gateway_client(
            url="https://127.0.0.1:8888",
            token="test-token",
            verify_ssl=True,
            ca_certs="/tmp/papermill-https-test/server-cert.pem",
        )

        args = client.load_connection_args()

        assert args["validate_cert"] is True
        assert args["ca_certs"] == "/tmp/papermill-https-test/server-cert.pem"
        assert not args.get("client_cert")
    finally:
        GatewayClient.clear_instance()


def test_gateway_engine_rejects_unknown_gateway_arguments(engine_mocks):
    gateway_kernel, _, _ = engine_mocks

    with pytest.raises(TypeError, match="gateway_bogus|bogus"):
        gateway_kernel.GatewayKernelEngine.execute_managed_notebook(
            nb_man=Mock(),
            kernel_name="python3",
            gateway_url="https://jupyter.example.com",
            gateway_bogus=1,
        )


def test_kernel_manager_respects_owns_kernel_false():
    """Regression: a redeclared ``owns_kernel`` trait silently stayed True."""
    from jupyter_server.gateway.gateway_client import GatewayClient

    from airflow.providers.papermill.hooks.gateway_kernel import PapermillGatewayKernelManager

    try:
        configure_gateway_client(url="http://127.0.0.1:8888")
        assert PapermillGatewayKernelManager(owns_kernel=False).owns_kernel is False
        assert PapermillGatewayKernelManager().owns_kernel is True
    finally:
        GatewayClient.clear_instance()


@pytest.mark.parametrize(
    ("verify_ssl", "expected_cert_reqs"),
    [(True, None), (False, "CERT_NONE")],
)
def test_client_websocket_sends_auth_header_and_ssl_options(monkeypatch, verify_ssl, expected_cert_reqs):
    """Regression: the override was named ``start_channel`` and never ran (websocket got 403)."""
    import ssl

    from jupyter_core.utils import run_sync
    from jupyter_server.gateway.gateway_client import GatewayClient

    from airflow.providers.papermill.hooks import gateway_kernel

    create_connection = Mock(side_effect=RuntimeError("stop after connect"))
    monkeypatch.setattr(gateway_kernel.websocket, "create_connection", create_connection)

    try:
        configure_gateway_client(
            url="https://gateway.example.com",
            token="secret",
            verify_ssl=verify_ssl,
            kernels_endpoint="/api/kernels",
        )
        kc = gateway_kernel.PapermillGatewayKernelClient(kernel_id="abc")
        with pytest.raises(RuntimeError, match="stop after connect"):
            run_sync(kc.start_channels)()
        kc.stop_channels()  # must not raise when the websocket never opened
    finally:
        GatewayClient.clear_instance()

    (ws_url,), kwargs = create_connection.call_args
    assert ws_url == "wss://gateway.example.com/api/kernels/abc/channels"
    assert kwargs["header"]["Authorization"] == "token secret"
    if expected_cert_reqs:
        assert kwargs["sslopt"]["cert_reqs"] == ssl.CERT_NONE
        assert kwargs["sslopt"]["check_hostname"] is False
    else:
        assert "cert_reqs" not in kwargs["sslopt"]