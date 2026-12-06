from pipeline import extract


class FakeResp:
    def __init__(self, status, body):
        self.status_code, self._body, self.text = status, body, str(body)

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), []

    def get(self, url, params, timeout):
        self.calls.append(dict(params))
        return self.responses.pop(0)


def test_where_clause_is_inclusive_and_bounded():
    assert extract.build_where("A", None) == "created_date >= 'A'"
    assert extract.build_where("A", "B") == "created_date >= 'A' AND created_date < 'B'"


def test_paging_stops_on_short_page(monkeypatch):
    monkeypatch.setattr(extract.time, "sleep", lambda s: None)
    s = FakeSession([FakeResp(200, [{"k": 1}, {"k": 2}]), FakeResp(200, [{"k": 3}])])
    pages = list(extract.extract_pages("u", "2026-01-01", page_size=2, session=s))
    assert [len(p) for p in pages] == [2, 1]
    assert [c["$offset"] for c in s.calls] == [0, 2]


def test_retries_on_server_error_and_respects_max_rows(monkeypatch):
    monkeypatch.setattr(extract.time, "sleep", lambda s: None)
    s = FakeSession([FakeResp(503, {"message": "Service unavailable"}), FakeResp(200, [{"k": 1}, {"k": 2}])])
    pages = list(extract.extract_pages("u", "2026-01-01", page_size=10, max_rows=2, session=s))
    assert pages == [[{"k": 1}, {"k": 2}]]
    assert s.calls[1]["$limit"] == 2
