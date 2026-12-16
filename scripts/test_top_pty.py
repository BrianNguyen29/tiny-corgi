"""Linux PTY smoke for the packaged dashboard, with no daemon or workload."""
import fcntl
import os
import pty
import select
import struct
import subprocess
import sys
import termios
import time


def smoke(binary, quit_key):
    master, slave = pty.openpty()
    before = termios.tcgetattr(slave)
    output = bytearray()
    deadline = time.monotonic() + 8

    def expect(token):
        while token not in output:
            if time.monotonic() > deadline or len(output) > 262144:
                raise AssertionError(f"Missing {token!r} after {len(output)} bytes")
            if select.select([master], [], [], 0.1)[0]:
                output.extend(os.read(master, 8192))

    def resize(rows, cols):
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', rows, cols, 0, 0))

    def attach():
        os.setsid()
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)

    try:
        resize(36, 120)
        with subprocess.Popen([binary, 'top', '--demo'], stdin=slave, stdout=slave,
                              preexec_fn=attach) as child:
            try:
                expect(b'DEMO')
                os.write(master, b'\t')
                expect(b'Sessions')
                resize(8, 34)
                expect(b'resize')
                output.clear()
                resize(24, 80)
                expect(b'Sessions')
                os.write(master, quit_key)
                expect(b'\x1b[?1049l')
                assert child.wait(timeout=3) == 0
                assert termios.tcgetattr(slave) == before
            finally:
                if child.poll() is None:
                    child.kill()
    finally:
        os.close(master)
        os.close(slave)


def reconnect_and_cancel(binary, directory):
    import json
    import socket
    from pathlib import Path

    endpoint = str(Path(directory) / 'test.sock')
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 30, 112, 0, 0))
    env = dict(os.environ, TINYCORGI_SESSION='test-owner')

    def screen(token):
        output = bytearray()
        deadline = time.monotonic() + 8
        while token not in output:
            if time.monotonic() > deadline or len(output) > 262144:
                raise AssertionError(f'missing {token!r} in {output[-180:]!r}')
            if select.select([master], [], [], .1)[0]:
                output.extend(os.read(master, 8192))

    def exchange(expected, response):
        connection, _ = server.accept()
        with connection:
            connection.settimeout(3)
            length = int.from_bytes(connection.recv(4, socket.MSG_WAITALL), 'big')
            assert 0 < length <= 1024 * 1024
            envelope = json.loads(connection.recv(length, socket.MSG_WAITALL))
            request = envelope['payload']
            assert request['type'] == expected, request
            envelope['payload'] = response
            data = json.dumps(envelope).encode()
            connection.sendall(len(data).to_bytes(4, 'big') + data)
            return request

    try:
        with socket.socket(socket.AF_UNIX) as server:
            server.settimeout(9)
            with subprocess.Popen([binary, 'top', '--control', '--interval', '5', '--socket', endpoint],
                                  stdin=slave, stdout=slave, env=env) as child:
                try:
                    screen(b'STALE')
                    server.bind(endpoint)
                    os.chmod(endpoint, 0o600)
                    server.listen(1)
                    job = dict(lease_id='tc_reconnect', session_id='test-owner', runner='cargo',
                               allocated_workers=1, reservation_mb=250, usage_mb=123, elapsed_sec=2)
                    status = dict(type='status_snapshot', mem_total_mb=2048, mem_available_mb=1024,
                                  headroom_mb=640, pressure_throttled=False, running=[job], queued=[], locks=[])
                    exchange('query_status', status)
                    screen(b'test-owner')
                    os.write(master, b'x')
                    screen(b'Cancel tc_reconnect')
                    os.write(master, b'y')
                    cancel = exchange('cancel_job', dict(type='heartbeat_ack', should_cancel=True))
                    assert cancel['lease_id'] == job['lease_id']
                    assert cancel['requester_session_id'] == job['session_id']
                    assert cancel['force'] is False
                    exchange('query_status', dict(status, running=[]))
                    screen(b'Nothing here yet')
                    os.write(master, b'q')
                    assert child.wait(timeout=3) == 0
                finally:
                    if child.poll() is None:
                        child.kill()
    finally:
        os.close(master)
        os.close(slave)


def synthetic_hundred_jobs(binary, directory):
    import json
    import socket
    from pathlib import Path

    endpoint = str(Path(directory) / 'hundred.sock')
    master, slave = pty.openpty()
    before = termios.tcgetattr(slave)
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 36, 120, 0, 0))
    env = dict(os.environ, TINYCORGI_SESSION='synthetic-pty-owner')
    output = bytearray()

    def read_until(token, deadline):
        while token not in output:
            if time.monotonic() > deadline or len(output) > 262144:
                raise AssertionError(f'missing {token!r} in {bytes(output[-180:])!r}')
            if select.select([master], [], [], .1)[0]:
                output.extend(os.read(master, 8192))

    def screen(token):
        output.clear()
        read_until(token, time.monotonic() + 8)

    def exchange(expected, response):
        connection, _ = server.accept()
        with connection:
            connection.settimeout(3)
            length = int.from_bytes(connection.recv(4, socket.MSG_WAITALL), 'big')
            assert 0 < length <= 1024 * 1024
            envelope = json.loads(connection.recv(length, socket.MSG_WAITALL))
            request = envelope['payload']
            assert request['type'] == expected, request
            envelope['payload'] = response
            data = json.dumps(envelope).encode()
            connection.sendall(len(data).to_bytes(4, 'big') + data)
            return request

    runners = ['cargo', 'pytest', 'vitest', 'go']
    running = [
        {
            'lease_id': f'tc_synthetic_{i:03d}',
            'session_id': 'synthetic-last-099' if i == 99 else f'synthetic-job-{i:03d}',
            'runner': 'LASTROW' if i == 99 else runners[i % len(runners)],
            'allocated_workers': 1 + i % 4,
            'reservation_mb': 256 + (i % 8) * 64,
            'usage_mb': 64 + (i % 5) * 32,
            'elapsed_sec': i,
        }
        for i in range(100)
    ]
    status = {
        'type': 'status_snapshot',
        'mem_total_mb': 16384,
        'mem_available_mb': 8192,
        'headroom_mb': 4096,
        'pressure_throttled': False,
        'running': running,
        'queued': [],
        'locks': [],
    }
    try:
        with socket.socket(socket.AF_UNIX) as server:
            server.settimeout(9)
            server.bind(endpoint)
            os.chmod(endpoint, 0o600)
            server.listen(1)
            output.clear()
            started = time.monotonic()
            with subprocess.Popen([binary, 'top', '--interval', '5', '--socket', endpoint],
                                  stdin=slave, stdout=slave, env=env) as child:
                try:
                    exchange('query_status', status)
                    read_until(b'synthetic-job-000', started + 8)
                    elapsed_ms = (time.monotonic() - started) * 1000
                    print(f'Synthetic 100-running-job snapshot: first data frame marker visible after {elapsed_ms:.1f} ms', flush=True)
                    read_until(b'Active jobs  100', started + 8)
                    os.write(master, b'/synthetic-last-099\r')
                    screen(b'LASTROW')
                    os.write(master, b'q')
                    screen(b'\x1b[?1049l')
                    assert child.wait(timeout=3) == 0
                    assert termios.tcgetattr(slave) == before
                finally:
                    if child.poll() is None:
                        child.kill()
    finally:
        os.close(master)
        os.close(slave)


if __name__ == '__main__':
    import tempfile
    for key in [b'q', b'\x03']:
        smoke(sys.argv[1], key)
    print('Dashboard PTY smoke passed')
    with tempfile.TemporaryDirectory() as root:
        reconnect_and_cancel(sys.argv[1], root)
    print('Reconnect and session-scoped cancellation passed')
    with tempfile.TemporaryDirectory() as root:
        synthetic_hundred_jobs(sys.argv[1], root)
    print('Synthetic 100-running-job snapshot passed')
