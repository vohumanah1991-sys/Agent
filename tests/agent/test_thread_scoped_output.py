"""Tests for agent.thread_scoped_output.thread_scoped_silence.

Behaviour contract: a thread inside ``thread_scoped_silence()`` has its
stdout/stderr routed to devnull, while every OTHER thread keeps writing to the
real stream — even concurrently, while the first thread is still inside the
context.  This is the property the old process-global
``contextlib.redirect_stdout(devnull)`` violated (issue #55769 / #55925).
"""

import io
import sys
import threading
import time

from agent import thread_scoped_output
from agent.thread_scoped_output import thread_scoped_silence


def _run_with_real_stream(fn):
    """Bind StringIO streams before first proxy install, then run ``fn``."""
    real_out = io.StringIO()
    real_err = io.StringIO()
    orig_out = sys.stdout
    orig_err = sys.stderr
    sys.stdout = real_out
    sys.stderr = real_err
    try:
        fn()
    finally:
        sys.stdout = orig_out
        sys.stderr = orig_err
    return real_out.getvalue()






def test_many_concurrent_silenced_and_loud_threads():
    """Stress: interleaved silenced/loud threads keep their respective fates."""
    start = threading.Event()
    results_lock = threading.Lock()

    def silenced(i):
        start.wait(timeout=2.0)
        with thread_scoped_silence():
            print(f"S{i}")
            time.sleep(0.05)

    def loud(i):
        start.wait(timeout=2.0)
        time.sleep(0.02)
        print(f"L{i}")

    def body():
        threads = []
        for i in range(5):
            threads.append(threading.Thread(target=silenced, args=(i,)))
            threads.append(threading.Thread(target=loud, args=(i,)))
        for t in threads:
            t.start()
        start.set()
        for t in threads:
            t.join(timeout=15.0)
        assert not any(t.is_alive() for t in threads), "straggler thread would truncate captured output"

    captured = _run_with_real_stream(body)
    for i in range(5):
        assert f"S{i}" not in captured, f"silenced S{i} leaked"
        assert f"L{i}" in captured, f"loud L{i} swallowed"


def test_stderr_is_also_routed_per_thread():
    proxy = thread_scoped_output._installed["stderr"]
    with thread_scoped_silence():
        sys.stderr.write("err-dropped\n")
    sys.stderr.write("err-kept\n")
    out = proxy._passthrough.getvalue()
    assert "err-dropped" not in out
    assert "err-kept" in out


def test_repeated_contexts_never_write_to_a_closed_sink():
    """The installed proxy must survive later silenced workers."""
    original = sys.stdout
    try:
        for _ in range(3):
            with thread_scoped_silence():
                sys.stdout.write("hidden\n")
            sys.stdout.write("")
    finally:
        sys.stdout = original


def test_temporary_stream_displacement_reuses_the_original_proxy_and_sink():
    """Temporary redirects cannot grow persistent devnull descriptors."""
    with thread_scoped_silence():
        pass
    proxies = dict(thread_scoped_output._installed)
    sinks = {attr: proxy._sink for attr, proxy in proxies.items()}

    for _ in range(5):
        for attr in ("stdout", "stderr"):
            temporary = io.StringIO()
            setattr(sys, attr, temporary)
            with thread_scoped_silence():
                assert getattr(sys, attr) is proxies[attr]
            temporary.close()
            # An unregistered write still targets the original passthrough,
            # never this now-closed temporary redirect.
            getattr(sys, attr).write("")

    assert thread_scoped_output._installed == proxies
    assert {attr: proxy._sink for attr, proxy in proxies.items()} == sinks
