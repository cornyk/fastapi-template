"""Pass explicit factory arguments to spawned Uvicorn reload workers.

Only this development module imports the optional reload server. Application
settings remain in the chosen file; neither globals nor environment variables
carry configuration between the supervisor and replacement workers.
"""

from collections.abc import Callable
from functools import partial
from typing import Any

from uvicorn import Config, Server
from uvicorn.supervisors import ChangeReload


class FactoryConfig(Config):
    """Retain an import string for watching and bind arguments in each fresh child."""

    def __init__(
        self, app: str, *, factory_kwargs: dict[str, str], **options: Any
    ) -> None:
        """Snapshot simple, picklable arguments and delegate server options to Uvicorn."""
        # Explicit non-secret arguments, such as the path selected by the host.
        self._factory_kwargs = dict(factory_kwargs)
        super().__init__(app, factory=True, reload=True, **options)

    def load_app(self) -> Callable:
        """Resolve the factory in the child, after each code reload, then bind its inputs."""
        return partial(super().load_app(), **self._factory_kwargs)


def run_reloading_factory(
    app: str, *, factory_kwargs: dict[str, str], **options: Any
) -> None:
    """Run Uvicorn's reload supervisor in the foreground and own its listening socket.

    Uvicorn's convenience run() cannot pass kwargs to an imported factory. Using
    its Config/Server/reload supervisor preserves normal spawn, reload and signal
    handling while carrying the selected path as serialized constructor data.
    """
    config = FactoryConfig(app, factory_kwargs=factory_kwargs, **options)
    server = Server(config)
    socket = config.bind_socket()
    try:
        ChangeReload(config, target=server.run, sockets=[socket]).run()
    finally:
        socket.close()
