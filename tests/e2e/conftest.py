import pytest
from cluster import Cluster


@pytest.fixture
def cluster(db, dsn, tmp_path, request):
    processes = Cluster(dsn, tmp_path, getattr(request, "param", None))
    try:
        processes.start_api()
        processes.start_scheduler()
        yield processes
    finally:
        processes.close()
