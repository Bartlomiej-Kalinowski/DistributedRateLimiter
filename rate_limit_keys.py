from __future__ import annotations


def sliding_window_key(client_id: str) -> str:
    return f"rate:{{{client_id}}}:sliding"


def fixed_window_key(client_id: str) -> str:
    return f"rate:{{{client_id}}}:fixed"


def naive_window_key(client_id: str) -> str:
    return f"rate:{{{client_id}}}:naive"


def client_keys(client_id: str) -> tuple[str, str, str]:
    return (
        sliding_window_key(client_id),
        fixed_window_key(client_id),
        naive_window_key(client_id),
    )
