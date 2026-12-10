from aiip_kit.errors import DependencyUnavailableError


class PublishNackError(DependencyUnavailableError):
    """Брокер явно отклонил публикацию."""
