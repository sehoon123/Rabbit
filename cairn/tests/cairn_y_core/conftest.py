TEST_INTERNAL_TOKEN = "cairn-core-test-token"


def configure_authenticated_test_client(monkeypatch):
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    return {"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}
