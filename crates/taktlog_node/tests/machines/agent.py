"""Runs a node on a machine, and stops the machine without a shutdown.

Usage: agent.py <address> <directory> <directory of the programs> <library without sync>

Only for machines of a test: each client can stop the machine, and change its firewall.
"""

import json
import os
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ADDRESS, DIRECTORY, PROGRAMS, NO_SYNC = sys.argv[1:]
CONFIG = os.path.join(DIRECTORY, "config.json")
MARKER = b"x" * 100_000
# For a test of this file on a developer machine.
DRY = os.environ.get("AGENT_DRY_RUN") == "1"
lock = threading.Lock()
process = None
boot = str(time.time())


def boot_id():
    if DRY:
        return boot
    with open("/proc/sys/kernel/random/boot_id") as file:
        return file.read().strip()


def write(name, content, sync):
    path = os.path.join(DIRECTORY, name)
    with open(path, "wb") as file:
        file.write(content)
        if sync:
            file.flush()
            os.fsync(file.fileno())
    if sync:
        directory = os.open(DIRECTORY, os.O_RDONLY)
        os.fsync(directory)
        os.close(directory)


def intact(name):
    try:
        with open(os.path.join(DIRECTORY, name), "rb") as file:
            return file.read() == MARKER
    except FileNotFoundError:
        return False


def stop():
    global process
    if process:
        process.send_signal(signal.SIGKILL)
        process.wait()
        process = None


def configuration():
    with open(CONFIG) as file:
        return json.load(file)


def start():
    """Starts the program of the last configuration. Its directory is `{dir}` in the arguments."""
    global process
    with lock:
        stop()
        if not os.path.exists(CONFIG):
            return
        config = configuration()
        directory = os.path.join(DIRECTORY, config["directory"])
        os.makedirs(directory, exist_ok=True)
        for name, content in config.get("files", {}).items():
            with open(os.path.join(directory, name), "w") as file:
                file.write(content)
        environment = dict(os.environ, **config["environment"])
        if not config["sync"]:
            environment["LD_PRELOAD"] = NO_SYNC
        arguments = [argument.replace("{dir}", directory) for argument in config["arguments"]]
        arguments.insert(0, os.path.join(PROGRAMS, config["program"]))
        with open(directory + ".log", "ab") as log:
            process = subprocess.Popen(arguments, env=environment, stderr=log)


def rules(value):
    """Replaces the faults of the network.

    The first list has ports of nodes, for this machine and for the others, and the second one
    ports of a bucket. `cut`: the connections close, and new ones fail. `hold`: no byte arrives.
    """
    chain = "TAKTLOG_TEST"
    targets = {"cut": ["REJECT", "--reject-with", "tcp-reset"], "hold": ["DROP"]}
    commands = [["-F", chain]]
    faults = [(value["node"], value["port"]), ("cut" if value["bucket"] else None, 443)]
    for fault, port in faults:
        for direction in ("--dport", "--sport") if fault else ():
            rule = ["-A", chain, "-p", "tcp", direction, str(port)]
            if fault == "cut":
                # The resets that close the connections must pass.
                commands.append([*rule, "--tcp-flags", "RST", "RST", "-j", "ACCEPT"])
            commands.append([*rule, "-j", *targets[fault]])
    if DRY:
        print("rules", commands, file=sys.stderr)
        return
    # The first call makes the chain. An error says that it is there.
    subprocess.run(["iptables", "-N", chain], check=False, stderr=subprocess.DEVNULL)
    for start in ("INPUT", "OUTPUT"):
        if subprocess.run(["iptables", "-C", start, "-j", chain], check=False, stderr=subprocess.DEVNULL).returncode:
            subprocess.run(["iptables", "-I", start, "-j", chain], check=True)
    for command in commands:
        subprocess.run(["iptables", *command], check=True)


def crash(at):
    global boot
    write("synced", MARKER, True)
    time.sleep(max(0, at - time.time() - 0.05))
    write("not-synced", MARKER, False)
    time.sleep(max(0, at - time.time()))
    if DRY:
        with lock:
            stop()
        time.sleep(1)
        boot = str(time.time())
        start()
        return
    with open("/proc/sysrq-trigger", "w") as file:
        file.write("b")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, value):
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        value = json.loads(self.rfile.read(length) or b"null")
        if self.path == "/status":
            markers = [intact("synced"), intact("not-synced")]
            code = process.poll() if process is not None else None
            alive = process is not None and code is None
            self.reply({"boot": boot_id(), "markers": markers, "alive": alive, "code": code})
        elif self.path == "/start":
            write("config.json", json.dumps(value).encode(), True)
            start()
            self.reply(None)
        elif self.path == "/signal":
            with lock:
                process.send_signal(value)
            self.reply(None)
        elif self.path == "/rules":
            rules(value)
            self.reply(None)
        elif self.path == "/crash":
            threading.Thread(target=crash, args=(time.time() + value,)).start()
            self.reply(None)
        elif self.path == "/log":
            with open(os.path.join(DIRECTORY, configuration()["directory"]) + ".log", "rb") as file:
                file.seek(max(0, os.path.getsize(file.name) - value))
                self.reply(file.read().decode(errors="replace"))
        elif self.path == "/size":
            size = 0
            for directory, _, names in os.walk(os.path.join(DIRECTORY, configuration()["directory"], value)):
                for name in names:
                    try:
                        size += os.path.getsize(os.path.join(directory, name))
                    except FileNotFoundError:
                        pass  # The node deleted it.
            self.reply(size)
        else:
            self.send_error(404)


start()
host, port = ADDRESS.rsplit(":", 1)
ThreadingHTTPServer((host, int(port)), Handler).serve_forever()
