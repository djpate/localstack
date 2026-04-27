from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture
def mock_esm_dependencies():
    """Mock the lambda_stores and get_function_version_from_arn used by EsmWorker constructor."""
    with patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.get_function_version_from_arn"
    ) as mock_get_fn, patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.lambda_stores"
    ) as mock_stores:
        mock_version = MagicMock()
        mock_version.id.account = "123456789012"
        mock_version.id.region = "us-east-1"
        mock_get_fn.return_value = mock_version
        mock_stores.__getitem__ = MagicMock(
            return_value=MagicMock(__getitem__=MagicMock(return_value=MagicMock()))
        )
        yield


def _make_esm_config(**overrides):
    base = {
        "UUID": "test-uuid-1234",
        "FunctionArn": "arn:aws:lambda:us-east-1:123456789012:function:my-func",
        "EventSourceArn": "arn:aws:sqs:us-east-1:123456789012:my-queue",
    }
    base.update(overrides)
    return base


class TestEsmWorkerConcurrency:
    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        1,
    )
    def test_default_concurrency_is_one(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 1

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_global_config_sets_concurrency(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        1,
    )
    def test_scaling_config_overrides_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 10})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 10

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_overrides_higher_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 3})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 3

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_below_two_uses_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={"MaximumConcurrency": 1})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        5,
    )
    def test_scaling_config_without_max_concurrency_uses_global(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        config = _make_esm_config(ScalingConfig={})
        worker = EsmWorker(esm_config=config, poller=poller)
        assert worker.concurrency == 5

    @patch(
        "localstack.services.lambda_.event_source_mapping.esm_worker.LAMBDA_EVENT_SOURCE_MAPPING_CONCURRENCY",
        0,
    )
    def test_global_config_zero_floors_to_one(self, mock_esm_dependencies):
        from localstack.services.lambda_.event_source_mapping.esm_worker import EsmWorker

        poller = MagicMock()
        worker = EsmWorker(esm_config=_make_esm_config(), poller=poller)
        assert worker.concurrency == 1
