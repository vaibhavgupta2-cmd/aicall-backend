from abc import ABC, abstractmethod

from botcall.streaming.agent.base_agent import BaseAgent
from botcall.streaming.models.agent import AgentConfig


class AbstractAgentFactory(ABC):
    @abstractmethod
    def create_agent(self, agent_config: AgentConfig, provider:str) -> BaseAgent:
        pass

