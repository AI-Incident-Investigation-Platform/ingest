from src.core.di.api import ApiProvider
from src.core.di.dragonfly import DragonflyProvider
from src.core.di.project_tokens import ProjectTokensProvider
from src.core.di.rabbitmq import RabbitmqProvider

providers = (DragonflyProvider(), ProjectTokensProvider(), RabbitmqProvider(), ApiProvider())
