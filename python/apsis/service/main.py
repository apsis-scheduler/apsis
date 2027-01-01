import asyncio
import logging
import os
from pathlib import Path
import re
import sanic
import sanic.response
import sanic.router
import signal
import socket
import stat
from urllib.parse import urlsplit

from apsis import __version__
from apsis.apsis import Apsis
from apsis.exc import JobsDirErrors
from apsis.jobs import load_jobs_dir
from apsis.lib.api import error
from apsis.lib.asyn import cancel_task
from apsis.sqlite import SqliteDB
from . import api, control, procstar
from . import DEFAULT_PORT

log = logging.getLogger(__name__)

# -------------------------------------------------------------------------------

SANIC_LOG_CONFIG = {
    **sanic.log.LOGGING_CONFIG_DEFAULTS,
    "formatters": {
        "generic": {
            "class": "apsis.lib.logging.Formatter",
        },
        "access": {
            "class": "apsis.lib.logging.AccessFormatter",
        },
    },
}
SANIC_LOG_CONFIG["loggers"]["sanic.access"]["propagate"] = False


class Router(sanic.router.Router):
    """
    Extended router that supports a catch-all path for missing pages.
    """

    CATCH_ALL_PATH = "/index.html"

    def get(self, path, method, host):
        try:
            return super().get(path, method, host)
        except sanic.router.NotFound:
            return self._get(self.CATCH_ALL_PATH, method, "")


app = sanic.Sanic("apsis", router=Router(), log_config=SANIC_LOG_CONFIG)
app.config.LOGO = None

# sanic sends a 503 if requests take longer to service than this
# motivation to increase is to prevent timeouts on /reload_jobs
app.config.RESPONSE_TIMEOUT = 180

# more forgiving for when slow browsers can't keep up with websocket messages
app.config.WEBSOCKET_PING_TIMEOUT = 300
app.config.WEBSOCKET_PING_INTERVAL = 100


# the default useradd name pattern, up to 32 characters, without the trailing $ for machine accounts
USER_RE = re.compile(r"[a-z_][a-z0-9_-]{0,31}")


@app.middleware("request")
async def set_user(request: sanic.Request) -> sanic.HTTPResponse | None:
    """
    Sets `request.ctx.user` from the proxy's X-Remote-User header with proxy
    auth enabled, or to none with it disabled.

    :return:
      With proxy auth enabled, a 401 response for a missing, repeated or
      invalid X-Remote-User, or a 403 response for an Origin on another host.
    """
    if not request.app.proxy_auth:
        request.ctx.user = None
        return
    users = request.headers.getall("X-Remote-User", [])
    user = users[0].split("@", 1)[0].lower() if len(users) == 1 and users[0].isascii() else ""
    if USER_RE.fullmatch(user) is None:
        return error("missing or invalid X-Remote-User", 401)
    origin = request.headers.get("Origin")
    if origin is not None:
        try:
            origin_host = urlsplit(origin).hostname
        except ValueError:
            origin_host = None
        if origin_host != request.server_name:
            return error(f"cross origin request from {origin!r}", 403)
    request.ctx.user = user


app.blueprint(api.API, url_prefix="/api/v1")
app.blueprint(control.API, url_prefix="/api/control")
app.blueprint(procstar.API, url_prefix="/api/procstar")

vue_dir = Path(__file__).parent / "vue"
assert vue_dir.is_dir()

# The SPA.
app.static("/index.html", str(vue_dir / "index.html"))
# Web assets.
app.static("/static", str(vue_dir / "static"))

# -------------------------------------------------------------------------------


def build_apsis(cfg):
    db_cfg = cfg["database"]
    db_path = db_cfg["path"]

    log.info(f"opening state file {db_path}")
    db = SqliteDB.open(db_path, timeout=db_cfg.get("timeout"))

    job_dir = cfg["job_dir"]
    log.info(f"opening jobs dir {job_dir}")
    try:
        jobs = asyncio.get_event_loop().run_until_complete(load_jobs_dir(job_dir))
    except JobsDirErrors as exc:
        for err in exc.errors:
            log.error(f"job {err.job_id}: {err}")
        raise

    return Apsis(cfg, jobs, db)


def find_unix_dir_problem(path: Path) -> str | None:
    """
    Returns why another user could replace a folder holding `path`, up to the
    first sticky one, or None.
    """
    parent = Path(os.path.abspath(path.parent))
    for folder in (parent, *parent.parents):
        st = os.lstat(folder)
        if stat.S_ISLNK(st.st_mode):
            return f"socket folder {folder} is a symlink"
        if st.st_mode & stat.S_ISVTX:
            return None
        if st.st_uid not in (os.geteuid(), 0):
            return f"socket folder {folder} is owned by another user"
        if st.st_mode & 0o022:
            return f"socket folder {folder} is writable by group or others"
    return None


def bind_unix(path: Path) -> socket.socket:
    """
    Binds a unix socket at `path` that only its owner and group can connect to,
    creating its directory and warning about one other users could replace, and
    replacing a stale socket file but not one a server is listening on.
    """
    umask = os.umask(0o022)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    finally:
        os.umask(umask)
    problem = find_unix_dir_problem(path)
    if problem is not None:
        log.error(f"{problem}, so another user could replace the socket")
    if path.is_socket():
        with socket.socket(socket.AF_UNIX) as probe:
            try:
                probe.connect(str(path))
            except ConnectionRefusedError:
                path.unlink()
            else:
                raise RuntimeError(f"something is already serving on {path}")
    sock = socket.socket(socket.AF_UNIX)
    umask = os.umask(0o117)
    try:
        sock.bind(str(path))
    finally:
        os.umask(umask)
    sock.listen()
    return sock


# FIXME: Get host, port from config.
def serve(cfg, host="127.0.0.1", port=DEFAULT_PORT, debug=False, unix: Path | None = None):
    """
    Runs the Apsis service.

    :param unix:
      Path of a unix socket to serve on instead of `host` and `port`.
    :return:
      True if the service should be restarted on exit.
    """
    log.info(f"starting Apsis {__version__} service")

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    if debug:
        loop.set_debug(True)

    addr = {"host": host, "port": port} if unix is None else {"sock": bind_unix(unix)}

    apsis = build_apsis(cfg)

    app.apsis = apsis
    # Flag to indicate whether to restart after shutting down.
    app.restart = False
    app.running = True  # FIXME: ??  Remove?
    app.proxy_auth = cfg["proxy_auth"]["enabled"]

    # Set up the HTTP server.
    log.info("starting HTTP service")
    server = app.create_server(**addr, debug=debug, return_asyncio_server=True)
    server_task = asyncio.ensure_future(server)

    # Get Apsis running.
    restore_task = asyncio.ensure_future(apsis.restore())
    apsis.start_loops()

    # Shut down on signals; this is the correct way to request shutdown.
    def on_shutdown(signum):
        if signum == signal.SIGINT:
            # If this was actually from the keyboard, there'll be a ^C to the
            # console without a newline; add it.
            print()
        log.error(f"caught {signal.Signals(signum).name}")

        async def stop():
            try:
                # Clean up the restore task.
                await cancel_task(restore_task, "restore", log)
                # Shut down the Sanic web service.
                await cancel_task(server_task, "Sanic", log)

                # Shut down Apsis and all its bits.
                await apsis.shut_down()

            finally:
                # Then tell the asyncio event loop to stop.
                log.info("stopping event loop")
                asyncio.get_event_loop().stop()

        asyncio.ensure_future(stop())

    log.info("setting signal handlers")
    # instead of KeyboardInterrupt
    loop.add_signal_handler(signal.SIGINT, on_shutdown, signal.SIGINT)
    loop.add_signal_handler(signal.SIGTERM, on_shutdown, signal.SIGTERM)

    log.info("service ready to run")
    try:
        loop.run_forever()
    finally:
        # Explicitly close the loop, so we find out about any pending tasks we
        # have incorrectly left behind.
        loop.close()
    log.info("service done")

    return app.restart
