from abc import ABC, abstractmethod

from botcall.streaming.action.base_action import BaseAction
from botcall.streaming.models.actions import ActionConfig


class AbstractActionFactory(ABC):
    @abstractmethod
    def create_action(self, action_config: ActionConfig, provider) -> BaseAction:
        pass

